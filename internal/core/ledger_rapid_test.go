package core_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"reflect"
	"sort"
	"testing"

	"github.com/Elia-Youssef/berth-demo/internal/core"
	"pgregory.net/rapid"
)

const ledgerBucketCount = 5

const (
	ledgerFree = iota
	ledgerReserved
	ledgerOccupied
	ledgerHeld
	ledgerDraining
)

// TestLedgerAgainstReferenceModel keeps a deliberately plain, test-owned ledger
// beside core. It does not call core transition helpers or inspect core state.
func TestLedgerAgainstReferenceModel(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ledger := newLedger()
		state := &core.State{}
		trace := make([]traceObservation, 0, 51)
		prelude := []core.Command{
			core.PodAdd{Pod: 0, PodName: "pod-0", Fleet: 0, FleetName: "fleet-0", Capacity: 3, Node: 0},
			core.PodAdd{Pod: 1, PodName: "pod-1", Fleet: 0, FleetName: "fleet-0", Capacity: 4, Node: 1},
			core.PodAdd{Pod: 2, PodName: "pod-2", Fleet: 1, FleetName: "fleet-1", Capacity: 2, Node: 0},
		}
		for _, command := range prelude {
			state = applyLedgerStep(t, state, ledger, command, &trace)
		}

		for step := 0; step < 48; step++ {
			state = applyLedgerStep(t, state, ledger, drawLedgerCommand(t, ledger), &trace)
		}
	})
}

func applyLedgerStep(t *rapid.T, state *core.State, ledger *referenceLedger, command core.Command, trace *[]traceObservation) *core.State {
	t.Helper()
	beforeVersion := state.Version()
	beforeFingerprint := state.Fingerprint()
	want := ledger.step(command)
	got, outcome, effect, err := state.Apply(command)
	gotReject := rejection(err)
	if want.reject != nil {
		if gotReject == nil {
			t.Fatalf("%T unexpectedly accepted: got outcome %#v", command, outcome)
			return state
		}
		if got != state || got.Version() != beforeVersion || got.Fingerprint() != beforeFingerprint {
			t.Fatalf("%T rejection changed snapshot", command)
		}
		if *gotReject != *want.reject {
			t.Fatalf("%T rejection = %#v, want %#v", command, *gotReject, *want.reject)
		}
		*trace = append(*trace, traceObservation{command: command, reject: *gotReject})
		assertReferenceSnapshot(t, got, ledger)
		assertTraceReplayClosure(t, *trace, got, ledger)
		return got
	}
	if err != nil {
		t.Fatalf("%T rejected: %v", command, err)
	}
	if got.Version() != beforeVersion+1 || got.Version() != ledger.version {
		t.Fatalf("%T version = %d, prior=%d ledger=%d", command, got.Version(), beforeVersion, ledger.version)
	}
	if !bytes.Equal(encodeOutcome(outcome), encodeOutcome(want.outcome)) {
		t.Fatalf("%T outcome = %x, want %x", command, encodeOutcome(outcome), encodeOutcome(want.outcome))
	}
	if effect.Replayed != want.replayed {
		t.Fatalf("%T replay flag = %v, want %v", command, effect.Replayed, want.replayed)
	}
	*trace = append(*trace, traceObservation{
		command:  command,
		accepted: true,
		outcome:  encodeOutcome(outcome),
		replayed: effect.Replayed,
	})
	assertReferenceSnapshot(t, got, ledger)
	assertTraceReplayClosure(t, *trace, got, ledger)
	return got
}

type traceObservation struct {
	command  core.Command
	accepted bool
	outcome  []byte
	replayed bool
	reject   core.RejectionError
}

func assertTraceReplayClosure(t *rapid.T, trace []traceObservation, current *core.State, ledger *referenceLedger) {
	t.Helper()
	rebuilt := &core.State{}
	for index, observation := range trace {
		beforeVersion := rebuilt.Version()
		beforeFingerprint := rebuilt.Fingerprint()
		next, outcome, effect, err := rebuilt.Apply(observation.command)
		gotReject := rejection(err)
		if !observation.accepted {
			if gotReject == nil || *gotReject != observation.reject {
				t.Fatalf("trace replay step %d (%T) rejection = %#v, want %#v", index, observation.command, gotReject, observation.reject)
			}
			if next != rebuilt || next.Version() != beforeVersion || next.Fingerprint() != beforeFingerprint {
				t.Fatalf("trace replay step %d (%T) rejection changed snapshot", index, observation.command)
			}
			continue
		}
		if err != nil {
			t.Fatalf("trace replay step %d (%T) rejected: %v", index, observation.command, err)
		}
		if next.Version() != beforeVersion+1 {
			t.Fatalf("trace replay step %d (%T) version = %d, prior = %d", index, observation.command, next.Version(), beforeVersion)
		}
		if encoded := encodeOutcome(outcome); !bytes.Equal(encoded, observation.outcome) {
			t.Fatalf("trace replay step %d (%T) outcome = %x, want %x", index, observation.command, encoded, observation.outcome)
		}
		if effect.Replayed != observation.replayed {
			t.Fatalf("trace replay step %d (%T) replay flag = %v, want %v", index, observation.command, effect.Replayed, observation.replayed)
		}
		rebuilt = next
	}

	if rebuilt.Version() != current.Version() || rebuilt.Fingerprint() != current.Fingerprint() {
		t.Fatalf("trace rebuild ended at version/fingerprint %d/%#x, current is %d/%#x", rebuilt.Version(), rebuilt.Fingerprint(), current.Version(), current.Fingerprint())
	}
	if got, want := projectState(rebuilt, ledger), projectState(current, ledger); !equalProjection(got, want) {
		t.Fatalf("trace rebuild public snapshot differs from current\n got: %#v\nwant: %#v", got, want)
	}
}

type ledgerResult struct {
	outcome  core.Outcome
	replayed bool
	reject   *core.RejectionError
}

type referenceLedger struct {
	now          core.Instant
	version      uint64
	pods         []ledgerPod
	podNames     []string
	fleets       []ledgerFleet
	sessionNames []string
	playerNames  []string
	sessions     []ledgerSession
	holds        []ledgerHold
	idem         map[core.IdempotencyKey]ledgerIdempotency
}

type ledgerFleet struct {
	id   core.FleetID
	name string
}

type ledgerPod struct {
	id                core.PodID
	fleet             core.FleetID
	capacity          uint16
	buckets           [ledgerBucketCount]uint16
	epoch             core.LeaseEpoch
	cordoned          bool
	draining          bool
	node              uint32
	heartbeatDeadline core.Instant
	drainDeadline     core.Instant
}

type ledgerSession struct {
	id                  core.SessionID
	fleet               core.FleetID
	pod                 core.PodID
	placed              bool
	phase               core.SessionPhase
	reservationDeadline core.Instant
	originalSeats       uint16
	activeSeats         uint16
	claimedSeats        uint16
	players             []core.PlayerID
}

type ledgerHold struct {
	session  core.SessionID
	player   core.PlayerID
	pod      core.PodID
	deadline core.Instant
	open     bool
}

type ledgerIdempotency struct {
	key     core.IdempotencyKey
	intent  ledgerIntent
	outcome core.Outcome
}

type ledgerIntent struct {
	session     core.SessionID
	sessionName string
	fleet       core.FleetID
	seats       uint16
	players     []core.PlayerID
	playerNames []string
	deadline    core.Instant
}

func newLedger() *referenceLedger {
	return &referenceLedger{idem: make(map[core.IdempotencyKey]ledgerIdempotency)}
}

func (l *referenceLedger) step(command core.Command) ledgerResult {
	switch value := command.(type) {
	case core.PodAdd:
		return l.podAdd(value)
	case core.Allocate:
		return l.allocate(value)
	case core.Confirm:
		return l.confirm(value)
	case core.Release:
		return l.release(value)
	case core.Disconnect:
		return l.disconnect(value)
	case core.Reconnect:
		return l.reconnect(value)
	case core.Heartbeat:
		return l.heartbeat(value)
	case core.Cordon:
		return l.cordon(value)
	case core.Uncordon:
		return l.uncordon(value)
	case core.Drain:
		return l.drain(value)
	case core.PodCrash:
		return l.crash(value)
	case core.Tick:
		return l.tick(value)
	default:
		return ledgerResult{reject: &core.RejectionError{Reason: core.InvalidRequest}}
	}
}

func (l *referenceLedger) accept(outcome core.Outcome) ledgerResult {
	l.version++
	outcome.Version = l.version
	return ledgerResult{outcome: outcome}
}

func (l *referenceLedger) reject(reason core.Reason, pod core.PodID, fleet core.FleetID, session core.SessionID, player core.PlayerID, requested, free uint16) ledgerResult {
	return ledgerResult{reject: &core.RejectionError{Reason: reason, Pod: pod, Fleet: fleet, Session: session, Player: player, Requested: requested, FreeSeats: free}}
}

func (l *referenceLedger) podAdd(command core.PodAdd) ledgerResult {
	if command.Capacity == 0 || command.PodName == "" || command.FleetName == "" || int(command.Fleet) > len(l.fleets) || int(command.Pod) > len(l.pods) {
		return l.reject(core.InvalidRequest, command.Pod, command.Fleet, 0, 0, 0, 0)
	}
	if int(command.Fleet) < len(l.fleets) && l.fleets[command.Fleet].name != command.FleetName {
		return l.reject(core.InvalidRequest, command.Pod, command.Fleet, 0, 0, 0, 0)
	}
	if int(command.Pod) < len(l.pods) {
		pod := l.pods[command.Pod]
		if l.podNames[command.Pod] != command.PodName || pod.fleet != command.Fleet || pod.capacity != command.Capacity || pod.node != command.Node {
			return l.reject(core.InvalidRequest, command.Pod, command.Fleet, 0, 0, 0, 0)
		}
	} else {
		if int(command.Fleet) == len(l.fleets) {
			l.fleets = append(l.fleets, ledgerFleet{id: command.Fleet, name: command.FleetName})
		}
		pod := ledgerPod{id: command.Pod, fleet: command.Fleet, capacity: command.Capacity, epoch: 1, node: command.Node}
		pod.buckets[ledgerFree] = command.Capacity
		l.pods = append(l.pods, pod)
		l.podNames = append(l.podNames, command.PodName)
	}
	l.retryDisplaced()
	pod := l.pods[command.Pod]
	return l.accept(core.Outcome{Pod: command.Pod, Epoch: pod.epoch})
}

func (l *referenceLedger) allocate(command core.Allocate) ledgerResult {
	intent, valid := ledgerCanonicalIntent(command)
	if !valid {
		return l.reject(core.InvalidRequest, 0, command.Fleet, command.Session, 0, command.Seats, 0)
	}
	if stored, ok := l.idem[command.Key]; ok {
		if !ledgerEqualIntent(intent, stored.intent) {
			return l.reject(core.IdempotencyConflict, 0, command.Fleet, command.Session, 0, command.Seats, 0)
		}
		l.version++
		return ledgerResult{outcome: stored.outcome, replayed: true}
	}
	if command.Deadline <= l.now || !l.hasFleet(command.Fleet) || l.sessionIndex(command.Session) >= 0 || !ledgerNameValid(l.sessionNames, uint32(command.Session), command.SessionName) || !l.playerNamesValid(intent.players, intent.playerNames) {
		return l.reject(core.InvalidRequest, 0, command.Fleet, command.Session, 0, command.Seats, 0)
	}
	podIndex, reject := l.bestPlacement(command.Fleet, command.Session, command.Seats)
	if reject != nil {
		return ledgerResult{reject: reject}
	}
	pod := &l.pods[podIndex]
	l.move(pod, ledgerFree, ledgerReserved, command.Seats)
	l.bindName(&l.sessionNames, uint32(command.Session), command.SessionName)
	l.bindPlayerNames(intent.players, intent.playerNames)
	l.sessions = append(l.sessions, ledgerSession{id: command.Session, fleet: command.Fleet, pod: pod.id, placed: true, phase: core.AwaitingConfirm, reservationDeadline: command.Deadline, originalSeats: command.Seats, activeSeats: command.Seats, claimedSeats: command.Seats, players: append([]core.PlayerID(nil), intent.players...)})
	sort.Slice(l.sessions, func(i, j int) bool { return l.sessions[i].id < l.sessions[j].id })
	result := l.accept(core.Outcome{Pod: pod.id, Session: command.Session, Seats: command.Seats, Epoch: pod.epoch})
	l.idem[command.Key] = ledgerIdempotency{key: command.Key, intent: intent, outcome: result.outcome}
	return result
}

func (l *referenceLedger) confirm(command core.Confirm) ledgerResult {
	index := l.sessionIndex(command.Session)
	if index < 0 {
		return l.reject(core.UnknownSession, 0, 0, command.Session, 0, 0, 0)
	}
	session := &l.sessions[index]
	if !session.placed || session.phase != core.AwaitingConfirm {
		return l.reject(core.InvalidTransition, 0, 0, command.Session, 0, 0, 0)
	}
	pod := &l.pods[session.pod]
	l.move(pod, ledgerReserved, ledgerOccupied, session.claimedSeats)
	session.phase = core.InPlay
	session.reservationDeadline = 0
	return l.accept(core.Outcome{Pod: pod.id, Session: session.id, Seats: session.claimedSeats, Epoch: pod.epoch})
}

func (l *referenceLedger) release(command core.Release) ledgerResult {
	index := l.sessionIndex(command.Session)
	if index < 0 {
		return l.reject(core.UnknownSession, 0, 0, command.Session, 0, 0, 0)
	}
	session := l.sessions[index]
	var epoch core.LeaseEpoch
	if session.placed {
		pod := &l.pods[session.pod]
		epoch = pod.epoch
		l.releaseClaims(pod, session)
	}
	l.sessions = append(l.sessions[:index], l.sessions[index+1:]...)
	l.removeSessionHolds(command.Session)
	return l.accept(core.Outcome{Pod: session.pod, Session: session.id, Seats: session.claimedSeats, Epoch: epoch})
}

func (l *referenceLedger) disconnect(command core.Disconnect) ledgerResult {
	if command.Deadline <= l.now {
		return l.reject(core.InvalidRequest, 0, 0, command.Session, command.Player, 0, 0)
	}
	index := l.sessionIndex(command.Session)
	if index < 0 {
		return l.reject(core.UnknownSession, 0, 0, command.Session, 0, 0, 0)
	}
	session := l.sessions[index]
	if !containsPlayer(session.players, command.Player) {
		return l.reject(core.UnknownPlayer, 0, 0, command.Session, command.Player, 0, 0)
	}
	if l.holdIndex(command.Session, command.Player) >= 0 || !session.placed || session.phase != core.InPlay {
		return l.reject(core.InvalidTransition, 0, 0, command.Session, command.Player, 0, 0)
	}
	pod := &l.pods[session.pod]
	l.move(pod, ledgerOccupied, ledgerHeld, 1)
	l.holds = append(l.holds, ledgerHold{session: command.Session, player: command.Player, pod: session.pod, deadline: command.Deadline, open: true})
	l.sortHolds()
	return l.accept(core.Outcome{Pod: pod.id, Session: session.id, Seats: 1, Epoch: pod.epoch})
}

func (l *referenceLedger) reconnect(command core.Reconnect) ledgerResult {
	index := l.sessionIndex(command.Session)
	if index < 0 {
		return l.reject(core.UnknownSession, 0, 0, command.Session, 0, 0, 0)
	}
	session := l.sessions[index]
	if !containsPlayer(session.players, command.Player) {
		return l.reject(core.UnknownPlayer, 0, 0, command.Session, command.Player, 0, 0)
	}
	holdIndex := l.holdIndex(command.Session, command.Player)
	if holdIndex < 0 {
		return l.reject(core.InvalidTransition, 0, 0, command.Session, command.Player, 0, 0)
	}
	hold := l.holds[holdIndex]
	if !hold.open || l.now >= hold.deadline {
		return l.reject(core.ReconnectWindowClosed, hold.pod, 0, command.Session, command.Player, 0, 0)
	}
	if !session.placed || session.phase != core.InPlay || hold.pod != session.pod {
		return l.reject(core.InvalidTransition, hold.pod, 0, command.Session, command.Player, 0, 0)
	}
	pod := &l.pods[session.pod]
	l.move(pod, ledgerHeld, ledgerOccupied, 1)
	l.holds = append(l.holds[:holdIndex], l.holds[holdIndex+1:]...)
	return l.accept(core.Outcome{Pod: pod.id, Session: session.id, Seats: 1, Epoch: pod.epoch})
}

func (l *referenceLedger) heartbeat(command core.Heartbeat) ledgerResult {
	if int(command.Pod) >= len(l.pods) {
		return l.reject(core.UnknownPod, command.Pod, 0, 0, 0, 0, 0)
	}
	pod := &l.pods[command.Pod]
	if command.Epoch != pod.epoch {
		return l.reject(core.StaleEpoch, command.Pod, 0, 0, 0, 0, 0)
	}
	if command.Deadline <= l.now {
		return l.reject(core.InvalidRequest, command.Pod, 0, 0, 0, 0, 0)
	}
	pod.heartbeatDeadline = command.Deadline
	return l.accept(core.Outcome{Pod: pod.id, Epoch: pod.epoch})
}

func (l *referenceLedger) cordon(command core.Cordon) ledgerResult {
	if int(command.Pod) >= len(l.pods) {
		return l.reject(core.UnknownPod, command.Pod, 0, 0, 0, 0, 0)
	}
	pod := &l.pods[command.Pod]
	pod.cordoned = true
	return l.accept(core.Outcome{Pod: pod.id, Epoch: pod.epoch})
}

func (l *referenceLedger) uncordon(command core.Uncordon) ledgerResult {
	if int(command.Pod) >= len(l.pods) {
		return l.reject(core.UnknownPod, command.Pod, 0, 0, 0, 0, 0)
	}
	pod := &l.pods[command.Pod]
	if pod.draining {
		return l.reject(core.PodDraining, command.Pod, 0, 0, 0, 0, 0)
	}
	pod.cordoned = false
	return l.accept(core.Outcome{Pod: pod.id, Epoch: pod.epoch})
}

func (l *referenceLedger) drain(command core.Drain) ledgerResult {
	if int(command.Pod) >= len(l.pods) {
		return l.reject(core.UnknownPod, command.Pod, 0, 0, 0, 0, 0)
	}
	if command.Deadline <= l.now {
		return l.reject(core.InvalidRequest, command.Pod, 0, 0, 0, 0, 0)
	}
	pod := &l.pods[command.Pod]
	pod.draining = true
	pod.drainDeadline = command.Deadline
	l.move(pod, ledgerFree, ledgerDraining, pod.buckets[ledgerFree])
	return l.accept(core.Outcome{Pod: pod.id, Epoch: pod.epoch})
}

func (l *referenceLedger) crash(command core.PodCrash) ledgerResult {
	if int(command.Pod) >= len(l.pods) {
		return l.reject(core.UnknownPod, command.Pod, 0, 0, 0, 0, 0)
	}
	pod := &l.pods[command.Pod]
	if uint32(pod.epoch) == ^uint32(0) {
		return l.reject(core.InvalidTransition, command.Pod, 0, 0, 0, 0, 0)
	}
	victims := l.displacePod(int(command.Pod))
	l.retrySelected(victims)
	pod = &l.pods[command.Pod]
	return l.accept(core.Outcome{Pod: pod.id, Epoch: pod.epoch})
}

func (l *referenceLedger) tick(command core.Tick) ledgerResult {
	if command.Now < l.now {
		return l.reject(core.InvalidRequest, 0, 0, 0, 0, 0, 0)
	}
	l.now = command.Now
	for index := 0; index < len(l.sessions); {
		session := l.sessions[index]
		if session.phase == core.AwaitingConfirm && session.reservationDeadline != 0 && l.now >= session.reservationDeadline {
			if session.placed {
				l.releaseClaims(&l.pods[session.pod], session)
			}
			l.sessions = append(l.sessions[:index], l.sessions[index+1:]...)
			l.removeSessionHolds(session.id)
			continue
		}
		index++
	}
	for holdIndex := range l.holds {
		hold := &l.holds[holdIndex]
		if !hold.open || hold.deadline == 0 || l.now < hold.deadline {
			continue
		}
		sessionIndex := l.sessionIndex(hold.session)
		if sessionIndex < 0 {
			continue
		}
		session := &l.sessions[sessionIndex]
		if session.placed {
			pod := &l.pods[session.pod]
			to := ledgerFree
			if pod.draining {
				to = ledgerDraining
			}
			l.move(pod, ledgerHeld, to, 1)
			session.claimedSeats--
		}
		session.activeSeats--
		hold.open = false
		hold.pod = session.pod
	}
	for podIndex := range l.pods {
		pod := l.pods[podIndex]
		if pod.heartbeatDeadline != 0 && l.now >= pod.heartbeatDeadline {
			l.displacePod(podIndex)
		}
	}
	l.retryDisplaced()
	return l.accept(core.Outcome{})
}

func (l *referenceLedger) displacePod(podIndex int) []core.SessionID {
	pod := &l.pods[podIndex]
	victims := make([]core.SessionID, 0)
	for sessionIndex := range l.sessions {
		session := &l.sessions[sessionIndex]
		if !session.placed || session.pod != pod.id {
			continue
		}
		l.releaseClaims(pod, *session)
		session.placed = false
		session.claimedSeats = 0
		victims = append(victims, session.id)
	}
	pod.epoch++
	pod.heartbeatDeadline = 0
	return victims
}

func (l *referenceLedger) retryDisplaced() {
	l.retrySelected(nil)
}

func (l *referenceLedger) retrySelected(only []core.SessionID) {
	for index := range l.sessions {
		session := &l.sessions[index]
		if session.placed || session.activeSeats == 0 || (only != nil && !containsSession(only, session.id)) {
			continue
		}
		podIndex, rejected := l.bestPlacement(session.fleet, session.id, session.activeSeats)
		if rejected != nil {
			continue
		}
		pod := &l.pods[podIndex]
		if session.phase == core.AwaitingConfirm {
			l.move(pod, ledgerFree, ledgerReserved, session.activeSeats)
		} else {
			held := l.openHoldCount(session.id)
			l.move(pod, ledgerFree, ledgerOccupied, session.activeSeats-held)
			l.move(pod, ledgerFree, ledgerHeld, held)
		}
		session.pod = pod.id
		session.placed = true
		session.claimedSeats = session.activeSeats
		for holdIndex := range l.holds {
			if l.holds[holdIndex].session == session.id && l.holds[holdIndex].open {
				l.holds[holdIndex].pod = pod.id
			}
		}
	}
}

func containsSession(sessions []core.SessionID, session core.SessionID) bool {
	for _, candidate := range sessions {
		if candidate == session {
			return true
		}
	}
	return false
}

func (l *referenceLedger) bestPlacement(fleet core.FleetID, session core.SessionID, requested uint16) (int, *core.RejectionError) {
	type candidate struct {
		index    int
		eligible bool
		free     uint16
		nodeFill uint32
		reject   *core.RejectionError
	}
	candidates := make([]candidate, 0)
	for index, pod := range l.pods {
		if pod.fleet != fleet {
			continue
		}
		entry := candidate{index: index, free: pod.buckets[ledgerFree], nodeFill: l.nodeFill(pod.node), eligible: true}
		switch {
		case pod.cordoned:
			entry.eligible = false
			entry.reject = &core.RejectionError{Reason: core.PodCordoned, Pod: pod.id, Fleet: fleet, Session: session, Requested: requested, FreeSeats: entry.free}
		case pod.draining:
			entry.eligible = false
			entry.reject = &core.RejectionError{Reason: core.PodDraining, Pod: pod.id, Fleet: fleet, Session: session, Requested: requested, FreeSeats: entry.free}
		case entry.free < requested:
			entry.eligible = false
			entry.reject = &core.RejectionError{Reason: core.CapacityExhausted, Pod: pod.id, Fleet: fleet, Session: session, Requested: requested, FreeSeats: entry.free}
		}
		candidates = append(candidates, entry)
	}
	if len(candidates) == 0 {
		return 0, &core.RejectionError{Reason: core.CapacityExhausted, Fleet: fleet, Session: session, Requested: requested}
	}
	sort.Slice(candidates, func(i, j int) bool {
		a, b := candidates[i], candidates[j]
		if a.eligible != b.eligible {
			return a.eligible
		}
		if a.free != b.free {
			return a.free < b.free
		}
		if a.nodeFill != b.nodeFill {
			return a.nodeFill > b.nodeFill
		}
		return l.pods[a.index].id < l.pods[b.index].id
	})
	if !candidates[0].eligible {
		return 0, candidates[0].reject
	}
	return candidates[0].index, nil
}

func (l *referenceLedger) nodeFill(node uint32) uint32 {
	var total uint32
	for _, pod := range l.pods {
		if pod.node == node {
			total += uint32(pod.buckets[ledgerReserved]) + uint32(pod.buckets[ledgerOccupied]) + uint32(pod.buckets[ledgerHeld])
		}
	}
	return total
}

func (l *referenceLedger) releaseClaims(pod *ledgerPod, session ledgerSession) {
	to := ledgerFree
	if pod.draining {
		to = ledgerDraining
	}
	if session.phase == core.AwaitingConfirm {
		l.move(pod, ledgerReserved, to, session.claimedSeats)
		return
	}
	held := l.openHoldCount(session.id)
	l.move(pod, ledgerOccupied, to, session.claimedSeats-held)
	l.move(pod, ledgerHeld, to, held)
}

func (l *referenceLedger) move(pod *ledgerPod, from, to int, seats uint16) {
	if seats == 0 || from == to {
		return
	}
	if pod.buckets[from] < seats {
		panic("reference ledger bucket underflow")
	}
	pod.buckets[from] -= seats
	pod.buckets[to] += seats
}

func (l *referenceLedger) hasFleet(id core.FleetID) bool {
	return int(id) < len(l.fleets) && l.fleets[id].id == id
}

func (l *referenceLedger) sessionIndex(id core.SessionID) int {
	for index, session := range l.sessions {
		if session.id == id {
			return index
		}
	}
	return -1
}

func (l *referenceLedger) holdIndex(session core.SessionID, player core.PlayerID) int {
	for index, hold := range l.holds {
		if hold.session == session && hold.player == player {
			return index
		}
	}
	return -1
}

func (l *referenceLedger) openHoldCount(session core.SessionID) uint16 {
	var total uint16
	for _, hold := range l.holds {
		if hold.session == session && hold.open {
			total++
		}
	}
	return total
}

func (l *referenceLedger) removeSessionHolds(session core.SessionID) {
	retained := l.holds[:0]
	for _, hold := range l.holds {
		if hold.session != session {
			retained = append(retained, hold)
		}
	}
	l.holds = retained
}

func (l *referenceLedger) sortHolds() {
	sort.Slice(l.holds, func(i, j int) bool {
		if l.holds[i].session != l.holds[j].session {
			return l.holds[i].session < l.holds[j].session
		}
		return l.holds[i].player < l.holds[j].player
	})
}

func (l *referenceLedger) playerNamesValid(players []core.PlayerID, names []string) bool {
	next := uint64(len(l.playerNames))
	for index, player := range players {
		id := uint64(player)
		if names[index] == "" || id > next {
			return false
		}
		if id < uint64(len(l.playerNames)) {
			if l.playerNames[id] != names[index] {
				return false
			}
		} else {
			next++
		}
	}
	return true
}

func (l *referenceLedger) bindName(names *[]string, id uint32, value string) {
	if int(id) == len(*names) {
		*names = append(*names, value)
	}
}

func (l *referenceLedger) bindPlayerNames(players []core.PlayerID, names []string) {
	for index, player := range players {
		if int(player) == len(l.playerNames) {
			l.playerNames = append(l.playerNames, names[index])
		}
	}
}

func ledgerNameValid(names []string, id uint32, value string) bool {
	return value != "" && int(id) <= len(names) && (int(id) == len(names) || names[id] == value)
}

func ledgerCanonicalIntent(command core.Allocate) (ledgerIntent, bool) {
	if command.Seats == 0 || command.SessionName == "" || len(command.Players) != int(command.Seats) || len(command.PlayerNames) != len(command.Players) {
		return ledgerIntent{}, false
	}
	type pair struct {
		player core.PlayerID
		name   string
	}
	pairs := make([]pair, len(command.Players))
	for index := range command.Players {
		if command.PlayerNames[index] == "" {
			return ledgerIntent{}, false
		}
		pairs[index] = pair{player: command.Players[index], name: command.PlayerNames[index]}
	}
	sort.Slice(pairs, func(i, j int) bool { return pairs[i].player < pairs[j].player })
	intent := ledgerIntent{session: command.Session, sessionName: command.SessionName, fleet: command.Fleet, seats: command.Seats, deadline: command.Deadline, players: make([]core.PlayerID, len(pairs)), playerNames: make([]string, len(pairs))}
	for index, pair := range pairs {
		if index > 0 && pairs[index-1].player == pair.player {
			return ledgerIntent{}, false
		}
		intent.players[index] = pair.player
		intent.playerNames[index] = pair.name
	}
	return intent, true
}

func ledgerEqualIntent(a, b ledgerIntent) bool {
	if a.session != b.session || a.sessionName != b.sessionName || a.fleet != b.fleet || a.seats != b.seats || a.deadline != b.deadline || len(a.players) != len(b.players) {
		return false
	}
	for index := range a.players {
		if a.players[index] != b.players[index] || a.playerNames[index] != b.playerNames[index] {
			return false
		}
	}
	return true
}

func containsPlayer(players []core.PlayerID, player core.PlayerID) bool {
	for _, candidate := range players {
		if candidate == player {
			return true
		}
	}
	return false
}

func drawLedgerCommand(t *rapid.T, ledger *referenceLedger) core.Command {
	kind := rapid.IntRange(0, 12).Draw(t, "kind")
	bad := rapid.IntRange(0, 4).Draw(t, "bad") == 0
	sessionID := func() core.SessionID {
		if len(ledger.sessions) == 0 || bad {
			return core.SessionID(len(ledger.sessionNames) + 3)
		}
		return ledger.sessions[rapid.IntRange(0, len(ledger.sessions)-1).Draw(t, "session")].id
	}
	podID := func() core.PodID {
		if bad {
			return core.PodID(len(ledger.pods) + 2)
		}
		return core.PodID(rapid.IntRange(0, len(ledger.pods)-1).Draw(t, "pod"))
	}
	switch kind {
	case 0: // allocate (new, replay, or deliberate key conflict)
		if len(ledger.idem) != 0 && rapid.IntRange(0, 2).Draw(t, "retry") == 0 {
			entries := ledger.sortedIdempotency()
			entry := entries[rapid.IntRange(0, len(entries)-1).Draw(t, "entry")]
			intent := entry.intent
			if bad {
				intent.seats++
			}
			players := append([]core.PlayerID(nil), intent.players...)
			names := append([]string(nil), intent.playerNames...)
			if len(players) == 2 {
				players[0], players[1] = players[1], players[0]
				names[0], names[1] = names[1], names[0]
			}
			return core.Allocate{Key: entry.key, Session: intent.session, SessionName: intent.sessionName, Fleet: intent.fleet, Seats: intent.seats, Players: players, PlayerNames: names, Deadline: intent.deadline}
		}
		seats := uint16(rapid.IntRange(1, 2).Draw(t, "seats"))
		session := core.SessionID(len(ledger.sessionNames))
		players := make([]core.PlayerID, seats)
		names := make([]string, seats)
		for index := range players {
			players[index] = core.PlayerID(len(ledger.playerNames) + index)
			names[index] = fmt.Sprintf("player-%d", players[index])
		}
		key := core.IdempotencyKey{}
		key[0] = byte(len(ledger.idem) + 1)
		key[1] = byte(rapid.IntRange(0, 255).Draw(t, "key"))
		return core.Allocate{Key: key, Session: session, SessionName: fmt.Sprintf("session-%d", session), Fleet: 0, Seats: seats, Players: players, PlayerNames: names, Deadline: ledger.now + core.Instant(rapid.IntRange(1, 5).Draw(t, "deadline"))}
	case 1:
		return core.Confirm{Session: sessionID()}
	case 2:
		return core.Release{Session: sessionID()}
	case 3:
		session := sessionID()
		return core.Disconnect{Session: session, Player: 0, Deadline: ledger.now + core.Instant(rapid.IntRange(1, 4).Draw(t, "hold-deadline"))}
	case 4:
		return core.Reconnect{Session: sessionID(), Player: 0}
	case 5:
		pod := podID()
		epoch := core.LeaseEpoch(1)
		if int(pod) < len(ledger.pods) && !bad {
			epoch = ledger.pods[pod].epoch
		}
		return core.Heartbeat{Pod: pod, Epoch: epoch, Deadline: ledger.now + core.Instant(rapid.IntRange(1, 5).Draw(t, "heartbeat-deadline"))}
	case 6:
		return core.Cordon{Pod: podID()}
	case 7:
		return core.Uncordon{Pod: podID()}
	case 8:
		return core.Drain{Pod: podID(), Deadline: ledger.now + core.Instant(rapid.IntRange(1, 5).Draw(t, "drain-deadline"))}
	case 9:
		if len(ledger.pods) < 4 && !bad {
			pod := core.PodID(len(ledger.pods))
			return core.PodAdd{Pod: pod, PodName: fmt.Sprintf("pod-%d", pod), Fleet: 0, FleetName: "fleet-0", Capacity: uint16(rapid.IntRange(1, 4).Draw(t, "capacity")), Node: uint32(pod % 2)}
		}
		return core.PodAdd{Pod: core.PodID(len(ledger.pods) + 1), PodName: "bad-pod", Fleet: 0, FleetName: "fleet-0", Capacity: 1}
	case 10:
		return core.PodCrash{Pod: podID()}
	default:
		now := ledger.now + core.Instant(rapid.IntRange(0, 4).Draw(t, "tick"))
		if bad {
			now = ledger.now - 1
		}
		return core.Tick{Now: now}
	}
}

func (l *referenceLedger) sortedIdempotency() []ledgerIdempotency {
	entries := make([]ledgerIdempotency, 0, len(l.idem))
	for _, entry := range l.idem {
		entries = append(entries, entry)
	}
	sort.Slice(entries, func(i, j int) bool { return bytes.Compare(entries[i].key[:], entries[j].key[:]) < 0 })
	return entries
}

func assertReferenceSnapshot(t *rapid.T, state *core.State, ledger *referenceLedger) {
	t.Helper()
	assertConservation(t, state)
	assertReconciliation(t, state)
	if got, want := projectState(state, ledger), ledger.projection(); !equalProjection(got, want) {
		t.Fatalf("public snapshot differs from ledger\n got: %#v\nwant: %#v", got, want)
	}
	if got, want := state.Fingerprint(), ledger.fingerprint(); got != want {
		t.Fatalf("fingerprint = %#x, want independently encoded %#x", got, want)
	}
}

func rejection(err error) *core.RejectionError {
	if err == nil {
		return nil
	}
	var value *core.RejectionError
	if errors.As(err, &value) {
		return value
	}
	return nil
}

func encodeOutcome(outcome core.Outcome) []byte {
	encoded := make([]byte, 0, 22)
	encoded = binary.BigEndian.AppendUint32(encoded, uint32(outcome.Pod))
	encoded = binary.BigEndian.AppendUint32(encoded, uint32(outcome.Session))
	encoded = binary.BigEndian.AppendUint16(encoded, outcome.Seats)
	encoded = binary.BigEndian.AppendUint32(encoded, uint32(outcome.Epoch))
	return binary.BigEndian.AppendUint64(encoded, outcome.Version)
}

type stateProjection struct {
	now          core.Instant
	version      uint64
	nameLookups  bool
	pods         []podProjection
	fleets       []ledgerFleet
	sessionNames []string
	playerNames  []string
	sessions     []sessionProjection
	holds        []holdProjection
}

type podProjection struct {
	id                core.PodID
	fleet             core.FleetID
	capacity          uint16
	buckets           [ledgerBucketCount]uint16
	epoch             core.LeaseEpoch
	cordoned          bool
	draining          bool
	node              uint32
	heartbeatDeadline core.Instant
	drainDeadline     core.Instant
}

type sessionProjection struct {
	id                  core.SessionID
	fleet               core.FleetID
	pod                 core.PodID
	placed              bool
	phase               core.SessionPhase
	reservationDeadline core.Instant
	originalSeats       uint16
	activeSeats         uint16
	claimedSeats        uint16
	players             []core.PlayerID
}

type holdProjection struct {
	session  core.SessionID
	player   core.PlayerID
	pod      core.PodID
	deadline core.Instant
	open     bool
}

func projectState(state *core.State, ledger *referenceLedger) stateProjection {
	projection := stateProjection{
		now:          state.Now(),
		version:      state.Version(),
		nameLookups:  true,
		sessionNames: append([]string(nil), ledger.sessionNames...),
		playerNames:  append([]string(nil), ledger.playerNames...),
	}
	for index, name := range ledger.podNames {
		got, ok := state.PodName(core.PodID(index))
		if !ok || got != name {
			projection.nameLookups = false
		}
	}
	for index, name := range ledger.sessionNames {
		got, ok := state.SessionName(core.SessionID(index))
		if !ok || got != name {
			projection.nameLookups = false
		}
	}
	for index, name := range ledger.playerNames {
		got, ok := state.PlayerName(core.PlayerID(index))
		if !ok || got != name {
			projection.nameLookups = false
		}
	}
	for _, pod := range state.Pods() {
		entry := podProjection{id: pod.ID, fleet: pod.Fleet, capacity: pod.Capacity, epoch: pod.Epoch, cordoned: pod.Cordoned, draining: pod.Draining, node: pod.NodeID, heartbeatDeadline: pod.HeartbeatDeadline, drainDeadline: pod.DrainDeadline}
		for bucket := 0; bucket < ledgerBucketCount; bucket++ {
			entry.buckets[bucket] = pod.Occ.Count(core.Bucket(bucket))
		}
		projection.pods = append(projection.pods, entry)
	}
	for _, fleet := range state.Fleets() {
		projection.fleets = append(projection.fleets, ledgerFleet{id: fleet.ID, name: fleet.Name})
	}
	for _, session := range state.Sessions() {
		projection.sessions = append(projection.sessions, sessionProjection{id: session.ID, fleet: session.Fleet, pod: session.Pod, placed: session.Placed, phase: session.Phase, reservationDeadline: session.ReservationDeadline, originalSeats: session.OriginalSeats, activeSeats: session.ActiveSeats, claimedSeats: session.ClaimedSeats, players: append([]core.PlayerID(nil), session.Players...)})
	}
	for _, hold := range state.Holds() {
		projection.holds = append(projection.holds, holdProjection{session: hold.Session, player: hold.Player, pod: hold.Pod, deadline: hold.Deadline, open: hold.Open})
	}
	return projection
}

func (l *referenceLedger) projection() stateProjection {
	projection := stateProjection{now: l.now, version: l.version, nameLookups: true, fleets: append([]ledgerFleet(nil), l.fleets...), sessionNames: append([]string(nil), l.sessionNames...), playerNames: append([]string(nil), l.playerNames...)}
	for _, pod := range l.pods {
		projection.pods = append(projection.pods, podProjection(pod))
	}
	for _, session := range l.sessions {
		projection.sessions = append(projection.sessions, sessionProjection{id: session.id, fleet: session.fleet, pod: session.pod, placed: session.placed, phase: session.phase, reservationDeadline: session.reservationDeadline, originalSeats: session.originalSeats, activeSeats: session.activeSeats, claimedSeats: session.claimedSeats, players: append([]core.PlayerID(nil), session.players...)})
	}
	for _, hold := range l.holds {
		projection.holds = append(projection.holds, holdProjection(hold))
	}
	return projection
}

func equalProjection(a, b stateProjection) bool {
	return reflect.DeepEqual(a, b)
}

func assertConservation(t *rapid.T, state *core.State) {
	t.Helper()
	for _, pod := range state.Pods() {
		var total uint32
		for bucket := 0; bucket < ledgerBucketCount; bucket++ {
			total += uint32(pod.Occ.Count(core.Bucket(bucket)))
		}
		if total != uint32(pod.Capacity) {
			t.Fatalf("pod %d partition = %d, capacity = %d", pod.ID, total, pod.Capacity)
		}
	}
}

func assertReconciliation(t *rapid.T, state *core.State) {
	t.Helper()
	for _, fleet := range state.Fleets() {
		var buckets, claims uint64
		for _, pod := range state.Pods() {
			if pod.Fleet == fleet.ID {
				buckets += uint64(pod.Occ.Count(core.Reserved)) + uint64(pod.Occ.Count(core.Occupied)) + uint64(pod.Occ.Count(core.HeldForReconnect))
			}
		}
		for _, session := range state.Sessions() {
			if session.Fleet == fleet.ID {
				claims += uint64(session.ClaimedSeats)
			}
		}
		if buckets != claims {
			t.Fatalf("fleet %d buckets=%d claims=%d", fleet.ID, buckets, claims)
		}
	}
}

func (l *referenceLedger) fingerprint() uint64 {
	encoded := make([]byte, 0, 256)
	appendByte := func(value byte) { encoded = append(encoded, value) }
	appendBool := func(value bool) {
		if value {
			appendByte(1)
		} else {
			appendByte(0)
		}
	}
	appendU16 := func(value uint16) { encoded = binary.BigEndian.AppendUint16(encoded, value) }
	appendU32 := func(value uint32) { encoded = binary.BigEndian.AppendUint32(encoded, value) }
	appendU64 := func(value uint64) { encoded = binary.BigEndian.AppendUint64(encoded, value) }
	appendCount := func(value int) { appendU32(uint32(value)) }
	appendName := func(value string) { appendCount(len(value)); encoded = append(encoded, value...) }
	appendNames := func(values []string) {
		appendCount(len(values))
		for _, value := range values {
			appendName(value)
		}
	}
	appendByte(1)
	appendU64(uint64(l.now))
	appendU64(l.version)
	appendByte(2)
	appendCount(len(l.fleets))
	for _, fleet := range l.fleets {
		appendU32(uint32(fleet.id))
		appendName(fleet.name)
	}
	appendByte(3)
	appendNames(l.podNames)
	appendByte(4)
	appendNames(l.sessionNames)
	appendByte(5)
	appendNames(l.playerNames)
	appendByte(6)
	appendCount(len(l.pods))
	for _, pod := range l.pods {
		appendU32(uint32(pod.id))
		appendU32(uint32(pod.fleet))
		appendU16(pod.capacity)
		for _, seats := range pod.buckets {
			appendU16(seats)
		}
		appendU32(uint32(pod.epoch))
		appendBool(pod.cordoned)
		appendBool(pod.draining)
		appendU32(pod.node)
		appendU64(uint64(pod.heartbeatDeadline))
		appendU64(uint64(pod.drainDeadline))
	}
	appendByte(7)
	appendCount(len(l.sessions))
	for _, session := range l.sessions {
		appendU32(uint32(session.id))
		appendU32(uint32(session.fleet))
		appendU32(uint32(session.pod))
		appendBool(session.placed)
		appendByte(byte(session.phase))
		appendU64(uint64(session.reservationDeadline))
		appendU16(session.originalSeats)
		appendU16(session.activeSeats)
		appendU16(session.claimedSeats)
		appendCount(len(session.players))
		for _, player := range session.players {
			appendU32(uint32(player))
		}
	}
	appendByte(8)
	appendCount(len(l.holds))
	for _, hold := range l.holds {
		appendU32(uint32(hold.session))
		appendU32(uint32(hold.player))
		appendU32(uint32(hold.pod))
		appendU64(uint64(hold.deadline))
		appendBool(hold.open)
	}
	appendByte(9)
	entries := l.sortedIdempotency()
	appendCount(len(entries))
	for _, entry := range entries {
		encoded = append(encoded, entry.key[:]...)
		appendU32(uint32(entry.intent.session))
		appendU32(uint32(entry.intent.fleet))
		appendU16(entry.intent.seats)
		appendU64(uint64(entry.intent.deadline))
		appendCount(len(entry.intent.players))
		for _, player := range entry.intent.players {
			appendU32(uint32(player))
		}
		appendU32(uint32(entry.outcome.Pod))
		appendU32(uint32(entry.outcome.Session))
		appendU16(entry.outcome.Seats)
		appendU32(uint32(entry.outcome.Epoch))
		appendU64(entry.outcome.Version)
	}
	hash := fnv.New64a()
	_, _ = hash.Write(encoded)
	return hash.Sum64()
}
