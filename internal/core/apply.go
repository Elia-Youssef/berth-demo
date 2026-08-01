package core

import (
	"cmp"
	"fmt"
	"slices"
)

// Placement describes one accepted session placement.
type Placement struct {
	Session SessionID
	Fleet   FleetID
	Pod     PodID
	Seats   uint16
	Epoch   LeaseEpoch
	Players []PlayerID
}

// Reclamation describes capacity reclaimed by a logical-time sweep.
type Reclamation struct {
	Session   SessionID
	Player    PlayerID
	HasPlayer bool
	Pod       PodID
	Seats     uint16
	From      Bucket
	To        Bucket
}

// Displacement describes a crash victim that could not yet be re-placed.
type Displacement struct {
	Session SessionID
	Seats   uint16
	Reason  RejectionError
}

// Effect contains deterministic observations and post-commit capabilities from one command.
type Effect struct {
	Placed       []Placement
	Replayed     bool
	Reclaimed    []Reclamation
	Candidates   []Candidate
	Displaced    []Displacement
	DrainOverdue []PodID
	Terminate    []Evictable
}

// Apply evaluates one command as a pure copy-on-write state transition.
func (s *State) Apply(command Command) (*State, Outcome, Effect, error) {
	if isNilCommand(command) {
		return s, Outcome{}, Effect{}, &RejectionError{Reason: InvalidRequest}
	}

	current := s
	if current == nil {
		current = &State{}
	}
	if current.version == ^uint64(0) {
		return s, Outcome{}, Effect{}, &RejectionError{Reason: InvalidTransition}
	}
	nextVersion := current.version + 1

	var (
		next    *State
		outcome Outcome
		effect  Effect
		err     error
	)
	switch command.Kind() {
	case KindAllocate:
		value, ok := command.(Allocate)
		if !ok {
			err = commandTypeError(command, KindAllocate)
			break
		}
		next, outcome, effect, err = current.applyAllocate(value, nextVersion)
	case KindConfirm:
		value, ok := command.(Confirm)
		if !ok {
			err = commandTypeError(command, KindConfirm)
			break
		}
		next, outcome, effect, err = current.applyConfirm(value, nextVersion)
	case KindRelease:
		value, ok := command.(Release)
		if !ok {
			err = commandTypeError(command, KindRelease)
			break
		}
		next, outcome, effect, err = current.applyRelease(value, nextVersion)
	case KindDisconnect:
		value, ok := command.(Disconnect)
		if !ok {
			err = commandTypeError(command, KindDisconnect)
			break
		}
		next, outcome, effect, err = current.applyDisconnect(value, nextVersion)
	case KindReconnect:
		value, ok := command.(Reconnect)
		if !ok {
			err = commandTypeError(command, KindReconnect)
			break
		}
		next, outcome, effect, err = current.applyReconnect(value, nextVersion)
	case KindHeartbeat:
		value, ok := command.(Heartbeat)
		if !ok {
			err = commandTypeError(command, KindHeartbeat)
			break
		}
		next, outcome, effect, err = current.applyHeartbeat(value, nextVersion)
	case KindCordon:
		value, ok := command.(Cordon)
		if !ok {
			err = commandTypeError(command, KindCordon)
			break
		}
		next, outcome, effect, err = current.applyCordon(value, nextVersion)
	case KindUncordon:
		value, ok := command.(Uncordon)
		if !ok {
			err = commandTypeError(command, KindUncordon)
			break
		}
		next, outcome, effect, err = current.applyUncordon(value, nextVersion)
	case KindDrain:
		value, ok := command.(Drain)
		if !ok {
			err = commandTypeError(command, KindDrain)
			break
		}
		next, outcome, effect, err = current.applyDrain(value, nextVersion)
	case KindPodAdd:
		value, ok := command.(PodAdd)
		if !ok {
			err = commandTypeError(command, KindPodAdd)
			break
		}
		next, outcome, effect, err = current.applyPodAdd(value, nextVersion)
	case KindPodCrash:
		value, ok := command.(PodCrash)
		if !ok {
			err = commandTypeError(command, KindPodCrash)
			break
		}
		next, outcome, effect, err = current.applyPodCrash(value, nextVersion)
	case KindTick:
		value, ok := command.(Tick)
		if !ok {
			err = commandTypeError(command, KindTick)
			break
		}
		next, outcome, effect, err = current.applyTick(value, nextVersion)
	default:
		err = &RejectionError{Reason: InvalidRequest}
	}
	if err != nil {
		return s, Outcome{}, effect, err
	}
	if err := validateState(next); err != nil {
		return s, Outcome{}, Effect{}, err
	}

	return next, outcome, effect, nil
}

func (s *State) applyAllocate(command Allocate, version uint64) (*State, Outcome, Effect, error) {
	intent, err := canonicalAllocationIntent(command)
	if err != nil {
		return nil, Outcome{}, Effect{}, err
	}
	if stored, ok := s.lookupIdempotency(command.Key); ok {
		if !equalAllocationIntent(intent, stored.Intent) {
			return nil, Outcome{}, Effect{}, &RejectionError{
				Reason:    IdempotencyConflict,
				Fleet:     command.Fleet,
				Session:   command.Session,
				Requested: command.Seats,
			}
		}
		next := s.shallowClone()
		next.version = version
		return next, stored.Outcome, Effect{Replayed: true}, nil
	}
	if command.Deadline <= s.now {
		return nil, Outcome{}, Effect{}, allocationRejection(InvalidRequest, command)
	}
	if _, ok := s.fleetAt(command.Fleet); !ok {
		return nil, Outcome{}, Effect{}, allocationRejection(InvalidRequest, command)
	}
	if _, found := s.sessionIndex(command.Session); found {
		return nil, Outcome{}, Effect{}, allocationRejection(SessionAlreadyPlaced, command)
	}
	if !validNameBinding(s.sessionNames, uint32(command.Session), command.SessionName) ||
		!validPlayerNameBindings(s.playerNames, intent.Players, intent.PlayerNames) {
		return nil, Outcome{}, Effect{}, allocationRejection(InvalidRequest, command)
	}

	candidates := s.placementCandidates(command.Fleet, command.Session, command.Seats)
	effect := Effect{Candidates: candidates}
	if len(candidates) == 0 || candidates[0].Rejected != nil {
		return nil, Outcome{}, effect, allocationFailure(command, candidates)
	}

	podIndex, ok := s.podIndex(candidates[0].Pod)
	if !ok {
		return nil, Outcome{}, Effect{}, transitionRejection(command.Session, candidates[0].Pod)
	}
	next := s.shallowClone()
	next.pods = slices.Clone(s.pods)
	if err := next.pods[podIndex].Occ.transfer(Free, Reserved, command.Seats); err != nil {
		return nil, Outcome{}, Effect{}, transitionRejection(command.Session, candidates[0].Pod)
	}
	next.sessionNames = withNameBinding(s.sessionNames, uint32(command.Session), command.SessionName)
	next.playerNames = withPlayerNameBindings(s.playerNames, intent.Players, intent.PlayerNames)
	next.sessions = slices.Clone(s.sessions)
	insertAt, _ := next.sessionIndex(command.Session)
	session := Session{
		ID:                  command.Session,
		Fleet:               command.Fleet,
		Pod:                 candidates[0].Pod,
		Placed:              true,
		Phase:               AwaitingConfirm,
		ReservationDeadline: command.Deadline,
		OriginalSeats:       command.Seats,
		ActiveSeats:         command.Seats,
		ClaimedSeats:        command.Seats,
		Players:             slices.Clip(slices.Clone(intent.Players)),
	}
	next.sessions = slices.Clip(slices.Insert(next.sessions, insertAt, session))
	next.version = version

	pod := next.pods[podIndex]
	outcome := Outcome{Pod: pod.ID, Session: command.Session, Seats: command.Seats, Epoch: pod.Epoch, Version: version}
	effect.Placed = []Placement{{
		Session: command.Session,
		Fleet:   command.Fleet,
		Pod:     pod.ID,
		Seats:   command.Seats,
		Epoch:   pod.Epoch,
		Players: slices.Clip(slices.Clone(intent.Players)),
	}}
	next = next.withIdempotency(IdempotencyEntry{Key: command.Key, Intent: intent, Outcome: outcome})
	return next, outcome, effect, nil
}

func (s *State) applyConfirm(command Confirm, version uint64) (*State, Outcome, Effect, error) {
	sessionIndex, found := s.sessionIndex(command.Session)
	if !found {
		return nil, Outcome{}, Effect{}, sessionRejection(UnknownSession, command.Session)
	}
	session := s.sessions[sessionIndex]
	if !session.Placed || session.Phase != AwaitingConfirm {
		return nil, Outcome{}, Effect{}, sessionRejection(InvalidTransition, command.Session)
	}
	podIndex, ok := s.podIndex(session.Pod)
	if !ok {
		return nil, Outcome{}, Effect{}, transitionRejection(session.ID, session.Pod)
	}

	next := s.shallowClone()
	next.pods = slices.Clone(s.pods)
	next.sessions = slices.Clone(s.sessions)
	if err := next.pods[podIndex].Occ.transfer(Reserved, Occupied, session.ClaimedSeats); err != nil {
		return nil, Outcome{}, Effect{}, transitionRejection(session.ID, session.Pod)
	}
	next.sessions[sessionIndex].Phase = InPlay
	next.sessions[sessionIndex].ReservationDeadline = 0
	next.version = version
	pod := next.pods[podIndex]
	return next, Outcome{Pod: pod.ID, Session: session.ID, Seats: session.ClaimedSeats, Epoch: pod.Epoch, Version: version}, Effect{}, nil
}

func (s *State) applyRelease(command Release, version uint64) (*State, Outcome, Effect, error) {
	sessionIndex, found := s.sessionIndex(command.Session)
	if !found {
		return nil, Outcome{}, Effect{}, sessionRejection(UnknownSession, command.Session)
	}
	session := s.sessions[sessionIndex]
	next := s.shallowClone()
	next.sessions = slices.Clone(s.sessions)
	next.holds = slices.Clone(s.holds)
	var (
		pod   Pod
		seats = session.ClaimedSeats
	)
	if session.Placed {
		podIndex, ok := s.podIndex(session.Pod)
		if !ok {
			return nil, Outcome{}, Effect{}, transitionRejection(session.ID, session.Pod)
		}
		next.pods = slices.Clone(s.pods)
		if err := releaseClaims(next, session, podIndex); err != nil {
			return nil, Outcome{}, Effect{}, err
		}
		pod = next.pods[podIndex]
	}
	next.holds = removeSessionHolds(s.holds, command.Session)
	next.sessions = slices.Clip(slices.Delete(next.sessions, sessionIndex, sessionIndex+1))
	next.version = version
	effect := Effect{}
	if session.Placed {
		appendTermination(&effect, pod)
	}
	return next, Outcome{Pod: session.Pod, Session: session.ID, Seats: seats, Epoch: pod.Epoch, Version: version}, effect, nil
}

func (s *State) applyDisconnect(command Disconnect, version uint64) (*State, Outcome, Effect, error) {
	if command.Deadline <= s.now {
		return nil, Outcome{}, Effect{}, &RejectionError{Reason: InvalidRequest, Session: command.Session, Player: command.Player}
	}
	sessionIndex, found := s.sessionIndex(command.Session)
	if !found {
		return nil, Outcome{}, Effect{}, sessionRejection(UnknownSession, command.Session)
	}
	session := s.sessions[sessionIndex]
	if !slices.Contains(session.Players, command.Player) {
		return nil, Outcome{}, Effect{}, &RejectionError{Reason: UnknownPlayer, Session: command.Session, Player: command.Player}
	}
	if _, found := s.holdIndex(command.Session, command.Player); found || !session.Placed || session.Phase != InPlay {
		return nil, Outcome{}, Effect{}, &RejectionError{Reason: InvalidTransition, Session: command.Session, Player: command.Player}
	}
	podIndex, ok := s.podIndex(session.Pod)
	if !ok {
		return nil, Outcome{}, Effect{}, transitionRejection(session.ID, session.Pod)
	}

	next := s.shallowClone()
	next.pods = slices.Clone(s.pods)
	next.sessions = slices.Clone(s.sessions)
	next.holds = slices.Clone(s.holds)
	if err := next.pods[podIndex].Occ.transfer(Occupied, HeldForReconnect, 1); err != nil {
		return nil, Outcome{}, Effect{}, transitionRejection(session.ID, session.Pod)
	}
	hold := Hold{Session: session.ID, Player: command.Player, Pod: session.Pod, Deadline: command.Deadline, Open: true}
	holdIndex, _ := next.holdIndex(session.ID, command.Player)
	next.holds = slices.Clip(slices.Insert(next.holds, holdIndex, hold))
	next.version = version
	pod := next.pods[podIndex]
	return next, Outcome{Pod: pod.ID, Session: session.ID, Seats: 1, Epoch: pod.Epoch, Version: version}, Effect{}, nil
}

func (s *State) applyReconnect(command Reconnect, version uint64) (*State, Outcome, Effect, error) {
	sessionIndex, found := s.sessionIndex(command.Session)
	if !found {
		return nil, Outcome{}, Effect{}, sessionRejection(UnknownSession, command.Session)
	}
	session := s.sessions[sessionIndex]
	if !slices.Contains(session.Players, command.Player) {
		return nil, Outcome{}, Effect{}, &RejectionError{Reason: UnknownPlayer, Session: command.Session, Player: command.Player}
	}
	holdIndex, found := s.holdIndex(command.Session, command.Player)
	if !found {
		return nil, Outcome{}, Effect{}, &RejectionError{Reason: InvalidTransition, Session: command.Session, Player: command.Player}
	}
	hold := s.holds[holdIndex]
	if !hold.Open || s.now >= hold.Deadline {
		return nil, Outcome{}, Effect{}, &RejectionError{Reason: ReconnectWindowClosed, Session: command.Session, Player: command.Player, Pod: hold.Pod}
	}
	if !session.Placed || session.Phase != InPlay || hold.Pod != session.Pod {
		return nil, Outcome{}, Effect{}, &RejectionError{Reason: InvalidTransition, Session: command.Session, Player: command.Player, Pod: hold.Pod}
	}
	podIndex, ok := s.podIndex(session.Pod)
	if !ok {
		return nil, Outcome{}, Effect{}, transitionRejection(session.ID, session.Pod)
	}

	next := s.shallowClone()
	next.pods = slices.Clone(s.pods)
	next.holds = slices.Clone(s.holds)
	if err := next.pods[podIndex].Occ.transfer(HeldForReconnect, Occupied, 1); err != nil {
		return nil, Outcome{}, Effect{}, transitionRejection(session.ID, session.Pod)
	}
	next.holds = slices.Clip(slices.Delete(next.holds, holdIndex, holdIndex+1))
	next.version = version
	pod := next.pods[podIndex]
	return next, Outcome{Pod: pod.ID, Session: session.ID, Seats: 1, Epoch: pod.Epoch, Version: version}, Effect{}, nil
}

func (s *State) applyHeartbeat(command Heartbeat, version uint64) (*State, Outcome, Effect, error) {
	podIndex, found := s.podIndex(command.Pod)
	if !found {
		return nil, Outcome{}, Effect{}, podRejection(UnknownPod, command.Pod)
	}
	pod := s.pods[podIndex]
	if command.Epoch != pod.Epoch {
		return nil, Outcome{}, Effect{}, podRejection(StaleEpoch, command.Pod)
	}
	if command.Deadline <= s.now {
		return nil, Outcome{}, Effect{}, podRejection(InvalidRequest, command.Pod)
	}
	next := s.shallowClone()
	next.pods = slices.Clone(s.pods)
	next.pods[podIndex].HeartbeatDeadline = command.Deadline
	next.version = version
	return next, Outcome{Pod: pod.ID, Epoch: pod.Epoch, Version: version}, Effect{}, nil
}

func (s *State) applyCordon(command Cordon, version uint64) (*State, Outcome, Effect, error) {
	podIndex, found := s.podIndex(command.Pod)
	if !found {
		return nil, Outcome{}, Effect{}, podRejection(UnknownPod, command.Pod)
	}
	next := s.shallowClone()
	next.pods = slices.Clone(s.pods)
	next.pods[podIndex].Cordoned = true
	next.version = version
	pod := next.pods[podIndex]
	return next, Outcome{Pod: pod.ID, Epoch: pod.Epoch, Version: version}, Effect{}, nil
}

func (s *State) applyUncordon(command Uncordon, version uint64) (*State, Outcome, Effect, error) {
	podIndex, found := s.podIndex(command.Pod)
	if !found {
		return nil, Outcome{}, Effect{}, podRejection(UnknownPod, command.Pod)
	}
	if s.pods[podIndex].Draining {
		return nil, Outcome{}, Effect{}, podRejection(PodDraining, command.Pod)
	}
	next := s.shallowClone()
	next.pods = slices.Clone(s.pods)
	next.pods[podIndex].Cordoned = false
	next.version = version
	pod := next.pods[podIndex]
	return next, Outcome{Pod: pod.ID, Epoch: pod.Epoch, Version: version}, Effect{}, nil
}

func (s *State) applyDrain(command Drain, version uint64) (*State, Outcome, Effect, error) {
	podIndex, found := s.podIndex(command.Pod)
	if !found {
		return nil, Outcome{}, Effect{}, podRejection(UnknownPod, command.Pod)
	}
	if command.Deadline <= s.now {
		return nil, Outcome{}, Effect{}, podRejection(InvalidRequest, command.Pod)
	}
	next := s.shallowClone()
	next.pods = slices.Clone(s.pods)
	pod := &next.pods[podIndex]
	pod.Draining = true
	pod.DrainDeadline = command.Deadline
	if err := pod.Occ.transfer(Free, Draining, pod.Occ.Free()); err != nil {
		return nil, Outcome{}, Effect{}, transitionRejection(0, pod.ID)
	}
	next.version = version
	effect := Effect{}
	appendTermination(&effect, *pod)
	return next, Outcome{Pod: pod.ID, Epoch: pod.Epoch, Version: version}, effect, nil
}

func (s *State) applyPodAdd(command PodAdd, version uint64) (*State, Outcome, Effect, error) {
	if command.Capacity == 0 || command.PodName == "" || command.FleetName == "" {
		return nil, Outcome{}, Effect{}, &RejectionError{Reason: InvalidRequest, Pod: command.Pod, Fleet: command.Fleet}
	}
	fleetIndex := int(uint32(command.Fleet))
	if fleetIndex > len(s.fleets) {
		return nil, Outcome{}, Effect{}, &RejectionError{Reason: InvalidRequest, Pod: command.Pod, Fleet: command.Fleet}
	}
	if fleetIndex < len(s.fleets) && (s.fleets[fleetIndex].ID != command.Fleet || s.fleets[fleetIndex].Name != command.FleetName) {
		return nil, Outcome{}, Effect{}, &RejectionError{Reason: InvalidRequest, Pod: command.Pod, Fleet: command.Fleet}
	}
	podIndex := int(uint32(command.Pod))
	if podIndex > len(s.pods) || !validNameBinding(s.podNames, uint32(command.Pod), command.PodName) {
		return nil, Outcome{}, Effect{}, &RejectionError{Reason: InvalidRequest, Pod: command.Pod, Fleet: command.Fleet}
	}
	if podIndex < len(s.pods) {
		pod := s.pods[podIndex]
		if pod.ID != command.Pod || pod.Fleet != command.Fleet || pod.Capacity != command.Capacity || pod.NodeID != command.Node {
			return nil, Outcome{}, Effect{}, &RejectionError{Reason: InvalidRequest, Pod: command.Pod, Fleet: command.Fleet}
		}
	}

	next := s.shallowClone()
	if fleetIndex == len(s.fleets) {
		next.fleets = slices.Clip(append(slices.Clone(s.fleets), Fleet{ID: command.Fleet, Name: command.FleetName}))
	}
	if podIndex == len(s.pods) {
		next.pods = slices.Clip(append(slices.Clone(s.pods), Pod{
			ID:       command.Pod,
			Fleet:    command.Fleet,
			Capacity: command.Capacity,
			Occ:      newOccupancy(command.Capacity),
			Epoch:    1,
			NodeID:   command.Node,
		}))
		next.podNames = withNameBinding(s.podNames, uint32(command.Pod), command.PodName)
	} else {
		next.pods = slices.Clone(s.pods)
	}
	next.sessions = slices.Clone(s.sessions)
	next.holds = slices.Clone(s.holds)
	effect := Effect{}
	if err := retryDisplaced(next, nil, &effect); err != nil {
		return nil, Outcome{}, Effect{}, err
	}
	next.version = version
	pod := next.pods[podIndex]
	return next, Outcome{Pod: pod.ID, Epoch: pod.Epoch, Version: version}, effect, nil
}

func (s *State) applyPodCrash(command PodCrash, version uint64) (*State, Outcome, Effect, error) {
	podIndex, found := s.podIndex(command.Pod)
	if !found {
		return nil, Outcome{}, Effect{}, podRejection(UnknownPod, command.Pod)
	}
	if uint32(s.pods[podIndex].Epoch) == ^uint32(0) {
		return nil, Outcome{}, Effect{}, podRejection(InvalidTransition, command.Pod)
	}
	next := s.shallowClone()
	next.pods = slices.Clone(s.pods)
	next.sessions = slices.Clone(s.sessions)
	next.holds = slices.Clone(s.holds)
	victims, err := displacePod(next, podIndex)
	if err != nil {
		return nil, Outcome{}, Effect{}, err
	}
	effect := Effect{}
	if err := retryDisplaced(next, victims, &effect); err != nil {
		return nil, Outcome{}, Effect{}, err
	}
	appendTermination(&effect, next.pods[podIndex])
	next.version = version
	pod := next.pods[podIndex]
	return next, Outcome{Pod: pod.ID, Epoch: pod.Epoch, Version: version}, effect, nil
}

func (s *State) applyTick(command Tick, version uint64) (*State, Outcome, Effect, error) {
	if command.Now < s.now {
		return nil, Outcome{}, Effect{}, &RejectionError{Reason: InvalidRequest}
	}
	next, reclaimed, err := s.sweepLeases(command.Now)
	if err != nil {
		return nil, Outcome{}, Effect{}, err
	}
	effect := Effect{Reclaimed: reclaimed}
	placementMutation := false
	for _, pod := range next.pods {
		if pod.HeartbeatDeadline != 0 && command.Now >= pod.HeartbeatDeadline {
			placementMutation = true
			break
		}
	}
	if !placementMutation {
		for _, session := range next.sessions {
			if !session.Placed && session.ActiveSeats != 0 {
				placementMutation = true
				break
			}
		}
	}
	if placementMutation {
		next.pods = slices.Clone(next.pods)
		next.sessions = slices.Clone(next.sessions)
		next.holds = slices.Clone(next.holds)
	}

	for podIndex := range next.pods {
		pod := next.pods[podIndex]
		if pod.HeartbeatDeadline != 0 && command.Now >= pod.HeartbeatDeadline && uint32(pod.Epoch) == ^uint32(0) {
			return nil, Outcome{}, Effect{}, podRejection(InvalidTransition, pod.ID)
		}
	}
	for podIndex := range next.pods {
		pod := next.pods[podIndex]
		if pod.HeartbeatDeadline == 0 || command.Now < pod.HeartbeatDeadline {
			continue
		}
		if _, err := displacePod(next, podIndex); err != nil {
			return nil, Outcome{}, Effect{}, err
		}
	}
	if err := retryDisplaced(next, nil, &effect); err != nil {
		return nil, Outcome{}, Effect{}, err
	}
	for _, pod := range next.pods {
		if pod.Draining && pod.DrainDeadline != 0 && command.Now >= pod.DrainDeadline {
			effect.DrainOverdue = append(effect.DrainOverdue, pod.ID)
		}
		appendTermination(&effect, pod)
	}
	next.version = version
	return next, Outcome{Version: version}, effect, nil
}

func commandTypeError(command Command, expected Kind) error {
	return fmt.Errorf("command kind %s has concrete type %T", expected, command)
}

func isNilCommand(command Command) bool {
	return command == nil ||
		command == (*Allocate)(nil) ||
		command == (*Confirm)(nil) ||
		command == (*Release)(nil) ||
		command == (*Disconnect)(nil) ||
		command == (*Reconnect)(nil) ||
		command == (*Heartbeat)(nil) ||
		command == (*Cordon)(nil) ||
		command == (*Uncordon)(nil) ||
		command == (*Drain)(nil) ||
		command == (*PodAdd)(nil) ||
		command == (*PodCrash)(nil) ||
		command == (*Tick)(nil)
}

func (s *State) podIndex(id PodID) (int, bool) {
	index := uint64(uint32(id))
	if index >= uint64(len(s.pods)) || s.pods[index].ID != id {
		return 0, false
	}
	return int(index), true
}

func (s *State) fleetAt(id FleetID) (Fleet, bool) {
	index := uint64(uint32(id))
	if index >= uint64(len(s.fleets)) || s.fleets[index].ID != id {
		return Fleet{}, false
	}
	return s.fleets[index], true
}

func (s *State) sessionIndex(id SessionID) (int, bool) {
	return slices.BinarySearchFunc(s.sessions, id, func(session Session, target SessionID) int {
		return cmp.Compare(session.ID, target)
	})
}

func (s *State) holdIndex(session SessionID, player PlayerID) (int, bool) {
	target := Hold{Session: session, Player: player}
	return slices.BinarySearchFunc(s.holds, target, func(hold, target Hold) int {
		return cmp.Or(cmp.Compare(hold.Session, target.Session), cmp.Compare(hold.Player, target.Player))
	})
}

func validNameBinding(names []string, id uint32, name string) bool {
	if name == "" || uint64(id) > uint64(len(names)) {
		return false
	}
	return uint64(id) == uint64(len(names)) || names[id] == name
}

func withNameBinding(names []string, id uint32, name string) []string {
	if uint64(id) < uint64(len(names)) {
		return names
	}
	return slices.Clip(append(slices.Clone(names), name))
}

func validPlayerNameBindings(names []string, players []PlayerID, playerNames []string) bool {
	next := uint64(len(names))
	for i, player := range players {
		id := uint64(uint32(player))
		if playerNames[i] == "" || id > next {
			return false
		}
		if id < uint64(len(names)) {
			if names[id] != playerNames[i] {
				return false
			}
			continue
		}
		next++
	}
	return true
}

func withPlayerNameBindings(names []string, players []PlayerID, playerNames []string) []string {
	next := names
	cloned := false
	for i, player := range players {
		if uint64(uint32(player)) != uint64(len(next)) {
			continue
		}
		if !cloned {
			next = slices.Clone(names)
			cloned = true
		}
		next = append(next, playerNames[i])
	}
	return slices.Clip(next)
}

func equalAllocationIntent(a, b AllocationIntent) bool {
	return a.Session == b.Session && a.SessionName == b.SessionName && a.Fleet == b.Fleet &&
		a.Seats == b.Seats && a.Deadline == b.Deadline && slices.Equal(a.Players, b.Players) &&
		slices.Equal(a.PlayerNames, b.PlayerNames)
}

func allocationRejection(reason Reason, command Allocate) *RejectionError {
	return &RejectionError{Reason: reason, Fleet: command.Fleet, Session: command.Session, Requested: command.Seats}
}

func allocationFailure(command Allocate, candidates []Candidate) *RejectionError {
	if len(candidates) == 0 || candidates[0].Rejected == nil {
		return allocationRejection(CapacityExhausted, command)
	}
	rejection := *candidates[0].Rejected
	return &rejection
}

func sessionRejection(reason Reason, session SessionID) *RejectionError {
	return &RejectionError{Reason: reason, Session: session}
}

func podRejection(reason Reason, pod PodID) *RejectionError {
	return &RejectionError{Reason: reason, Pod: pod}
}

func transitionRejection(session SessionID, pod PodID) *RejectionError {
	return &RejectionError{Reason: InvalidTransition, Session: session, Pod: pod}
}

func releaseClaims(state *State, session Session, podIndex int) error {
	pod := &state.pods[podIndex]
	destination := Free
	if pod.Draining {
		destination = Draining
	}
	if session.Phase == AwaitingConfirm {
		if err := pod.Occ.transfer(Reserved, destination, session.ClaimedSeats); err != nil {
			return transitionRejection(session.ID, pod.ID)
		}
		return nil
	}
	held := openHoldCount(state.holds, session.ID)
	if held > session.ClaimedSeats {
		return transitionRejection(session.ID, pod.ID)
	}
	if err := pod.Occ.transfer(Occupied, destination, session.ClaimedSeats-held); err != nil {
		return transitionRejection(session.ID, pod.ID)
	}
	if err := pod.Occ.transfer(HeldForReconnect, destination, held); err != nil {
		return transitionRejection(session.ID, pod.ID)
	}
	return nil
}

func removeSessionHolds(holds []Hold, session SessionID) []Hold {
	next := make([]Hold, 0, len(holds))
	for _, hold := range holds {
		if hold.Session != session {
			next = append(next, hold)
		}
	}
	return slices.Clip(next)
}

func openHoldCount(holds []Hold, session SessionID) uint16 {
	var count uint16
	for _, hold := range holds {
		if hold.Session == session && hold.Open {
			count++
		}
	}
	return count
}

func appendTermination(effect *Effect, pod Pod) {
	capability, err := NewEvictable(pod)
	if err == nil {
		effect.Terminate = append(effect.Terminate, capability)
	}
}

func displacePod(state *State, podIndex int) ([]SessionID, error) {
	pod := &state.pods[podIndex]
	victims := make([]SessionID, 0)
	for sessionIndex := range state.sessions {
		session := state.sessions[sessionIndex]
		if !session.Placed || session.Pod != pod.ID {
			continue
		}
		if err := releaseClaims(state, session, podIndex); err != nil {
			return nil, err
		}
		state.sessions[sessionIndex].Placed = false
		state.sessions[sessionIndex].ClaimedSeats = 0
		victims = append(victims, session.ID)
	}
	pod.Epoch = LeaseEpoch(uint32(pod.Epoch) + 1)
	pod.HeartbeatDeadline = 0
	return victims, nil
}

func retryDisplaced(state *State, only []SessionID, effect *Effect) error {
	for sessionIndex := range state.sessions {
		session := state.sessions[sessionIndex]
		if session.Placed || session.ActiveSeats == 0 || (only != nil && !slices.Contains(only, session.ID)) {
			continue
		}
		candidates := state.placementCandidates(session.Fleet, session.ID, session.ActiveSeats)
		if len(candidates) == 0 || candidates[0].Rejected != nil {
			reason := allocationFailure(Allocate{Session: session.ID, Fleet: session.Fleet, Seats: session.ActiveSeats}, candidates)
			effect.Displaced = append(effect.Displaced, Displacement{Session: session.ID, Seats: session.ActiveSeats, Reason: *reason})
			continue
		}
		if err := placeExistingSession(state, sessionIndex, candidates[0].Pod, effect); err != nil {
			return err
		}
	}
	return nil
}

func placeExistingSession(state *State, sessionIndex int, podID PodID, effect *Effect) error {
	session := &state.sessions[sessionIndex]
	podIndex, ok := state.podIndex(podID)
	if !ok {
		return transitionRejection(session.ID, podID)
	}
	pod := &state.pods[podIndex]
	if session.Phase == AwaitingConfirm {
		if err := pod.Occ.transfer(Free, Reserved, session.ActiveSeats); err != nil {
			return transitionRejection(session.ID, podID)
		}
	} else {
		held := openHoldCount(state.holds, session.ID)
		if held > session.ActiveSeats {
			return transitionRejection(session.ID, podID)
		}
		if err := pod.Occ.transfer(Free, Occupied, session.ActiveSeats-held); err != nil {
			return transitionRejection(session.ID, podID)
		}
		if err := pod.Occ.transfer(Free, HeldForReconnect, held); err != nil {
			return transitionRejection(session.ID, podID)
		}
	}
	session.Pod = podID
	session.Placed = true
	session.ClaimedSeats = session.ActiveSeats
	for holdIndex := range state.holds {
		if state.holds[holdIndex].Session == session.ID && state.holds[holdIndex].Open {
			state.holds[holdIndex].Pod = podID
		}
	}
	effect.Placed = append(effect.Placed, Placement{
		Session: session.ID,
		Fleet:   session.Fleet,
		Pod:     podID,
		Seats:   session.ActiveSeats,
		Epoch:   pod.Epoch,
		Players: activePlayers(*session, state.holds),
	})
	return nil
}

func activePlayers(session Session, holds []Hold) []PlayerID {
	players := make([]PlayerID, 0, session.ActiveSeats)
	for _, player := range session.Players {
		holdIndex, found := slices.BinarySearchFunc(holds, Hold{Session: session.ID, Player: player}, func(hold, target Hold) int {
			return cmp.Or(cmp.Compare(hold.Session, target.Session), cmp.Compare(hold.Player, target.Player))
		})
		if found && !holds[holdIndex].Open {
			continue
		}
		players = append(players, player)
	}
	return slices.Clip(players)
}

func validateState(state *State) error {
	if state == nil || len(state.pods) != len(state.podNames) {
		return &RejectionError{Reason: InvalidTransition}
	}
	for index, pod := range state.pods {
		if uint64(index) != uint64(uint32(pod.ID)) || state.podNames[index] == "" || pod.Occ.Total() != uint32(pod.Capacity) || (pod.Draining && pod.Occ.Free() != 0) {
			return &RejectionError{Reason: InvalidTransition, Pod: pod.ID, Fleet: pod.Fleet}
		}
		if _, ok := state.fleetAt(pod.Fleet); !ok {
			return &RejectionError{Reason: InvalidTransition, Pod: pod.ID, Fleet: pod.Fleet}
		}
	}
	for index, fleet := range state.fleets {
		if uint64(index) != uint64(uint32(fleet.ID)) || fleet.Name == "" {
			return &RejectionError{Reason: InvalidTransition, Fleet: fleet.ID}
		}
	}
	for index, session := range state.sessions {
		if index > 0 && state.sessions[index-1].ID >= session.ID {
			return sessionRejection(InvalidTransition, session.ID)
		}
		if name, ok := nameAt(state.sessionNames, uint32(session.ID)); !ok || name == "" || session.OriginalSeats == 0 || session.ActiveSeats > session.OriginalSeats {
			return sessionRejection(InvalidTransition, session.ID)
		}
		if _, ok := state.fleetAt(session.Fleet); !ok || session.Phase > InPlay ||
			(session.Phase == AwaitingConfirm && session.ReservationDeadline == 0) ||
			(session.Phase == InPlay && session.ReservationDeadline != 0) {
			return sessionRejection(InvalidTransition, session.ID)
		}
		if (!session.Placed && session.ClaimedSeats != 0) || (session.Placed && session.ClaimedSeats != session.ActiveSeats) {
			return sessionRejection(InvalidTransition, session.ID)
		}
		if session.Placed {
			podIndex, ok := state.podIndex(session.Pod)
			if !ok || state.pods[podIndex].Fleet != session.Fleet {
				return transitionRejection(session.ID, session.Pod)
			}
		}
		if len(session.Players) != int(session.OriginalSeats) || !slices.IsSorted(session.Players) {
			return sessionRejection(InvalidTransition, session.ID)
		}
		for playerIndex, player := range session.Players {
			if playerIndex > 0 && session.Players[playerIndex-1] == player {
				return &RejectionError{Reason: InvalidTransition, Session: session.ID, Player: player}
			}
			if name, ok := nameAt(state.playerNames, uint32(player)); !ok || name == "" {
				return &RejectionError{Reason: InvalidTransition, Session: session.ID, Player: player}
			}
		}
		openHolds := uint16(0)
		closedHolds := uint16(0)
		for _, hold := range state.holds {
			if hold.Session != session.ID {
				continue
			}
			if !slices.Contains(session.Players, hold.Player) || session.Phase != InPlay || (hold.Open && session.Placed && hold.Pod != session.Pod) {
				return &RejectionError{Reason: InvalidTransition, Session: session.ID, Player: hold.Player, Pod: hold.Pod}
			}
			if hold.Open {
				openHolds++
			} else {
				closedHolds++
			}
		}
		if openHolds > session.ActiveSeats || uint32(closedHolds)+uint32(session.ActiveSeats) != uint32(session.OriginalSeats) {
			return sessionRejection(InvalidTransition, session.ID)
		}
	}
	for index, hold := range state.holds {
		if index > 0 {
			previous := state.holds[index-1]
			if cmp.Or(cmp.Compare(previous.Session, hold.Session), cmp.Compare(previous.Player, hold.Player)) >= 0 {
				return &RejectionError{Reason: InvalidTransition, Session: hold.Session, Player: hold.Player}
			}
		}
		if _, found := state.sessionIndex(hold.Session); !found {
			return &RejectionError{Reason: InvalidTransition, Session: hold.Session, Player: hold.Player}
		}
	}
	for _, fleet := range state.fleets {
		var accounted uint64
		for _, pod := range state.pods {
			if pod.Fleet != fleet.ID {
				continue
			}
			accounted += uint64(pod.Occ.Count(Reserved))
			accounted += uint64(pod.Occ.Count(Occupied))
			accounted += uint64(pod.Occ.Count(HeldForReconnect))
		}
		var claimed uint64
		for _, session := range state.sessions {
			if session.Fleet == fleet.ID {
				claimed += uint64(session.ClaimedSeats)
			}
		}
		if accounted != claimed {
			return &RejectionError{Reason: InvalidTransition, Fleet: fleet.ID}
		}
	}
	if len(state.idem) != len(state.idemLog) {
		return &RejectionError{Reason: InvalidTransition}
	}
	for index, entry := range state.idemLog {
		if index > 0 && slices.Compare(state.idemLog[index-1].Key[:], entry.Key[:]) >= 0 {
			return &RejectionError{Reason: InvalidTransition, Session: entry.Intent.Session, Fleet: entry.Intent.Fleet}
		}
		outcome, ok := state.idem[entry.Key]
		if !ok || outcome != entry.Outcome {
			return &RejectionError{Reason: InvalidTransition, Session: entry.Intent.Session, Fleet: entry.Intent.Fleet}
		}
		if name, ok := nameAt(state.sessionNames, uint32(entry.Intent.Session)); !ok || name != entry.Intent.SessionName ||
			entry.Intent.Seats == 0 || len(entry.Intent.Players) != int(entry.Intent.Seats) ||
			len(entry.Intent.PlayerNames) != len(entry.Intent.Players) || !slices.IsSorted(entry.Intent.Players) ||
			entry.Outcome.Session != entry.Intent.Session || entry.Outcome.Seats != entry.Intent.Seats {
			return &RejectionError{Reason: InvalidTransition, Session: entry.Intent.Session, Fleet: entry.Intent.Fleet}
		}
		for playerIndex, player := range entry.Intent.Players {
			if playerIndex > 0 && entry.Intent.Players[playerIndex-1] == player {
				return &RejectionError{Reason: InvalidTransition, Session: entry.Intent.Session, Player: player}
			}
			if name, ok := nameAt(state.playerNames, uint32(player)); !ok || name != entry.Intent.PlayerNames[playerIndex] {
				return &RejectionError{Reason: InvalidTransition, Session: entry.Intent.Session, Player: player}
			}
		}
	}
	return nil
}
