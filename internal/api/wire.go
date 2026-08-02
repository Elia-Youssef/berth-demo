package api

import (
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/Elia-Youssef/berth-demo/internal/core"
	"github.com/Elia-Youssef/berth-demo/internal/engine"
)

type fleetWire struct {
	ID   uint32 `json:"id"`
	Name string `json:"name"`
}

type occupancyWire struct {
	Free             uint16 `json:"free"`
	Reserved         uint16 `json:"reserved"`
	Occupied         uint16 `json:"occupied"`
	HeldForReconnect uint16 `json:"held_for_reconnect"`
	Draining         uint16 `json:"draining"`
}

type podWire struct {
	ID                uint32        `json:"id"`
	Name              string        `json:"name"`
	Fleet             uint32        `json:"fleet"`
	Capacity          uint16        `json:"capacity"`
	Epoch             uint32        `json:"epoch"`
	Node              uint32        `json:"node"`
	Cordoned          bool          `json:"cordoned"`
	Draining          bool          `json:"draining"`
	HeartbeatDeadline core.Instant  `json:"heartbeat_deadline"`
	DrainDeadline     core.Instant  `json:"drain_deadline"`
	Occupancy         occupancyWire `json:"occupancy"`
}

type playerWire struct {
	ID   uint32 `json:"id"`
	Name string `json:"name"`
}

type sessionWire struct {
	ID                  uint32       `json:"id"`
	Name                string       `json:"name"`
	Fleet               uint32       `json:"fleet"`
	Pod                 uint32       `json:"pod"`
	Placed              bool         `json:"placed"`
	Phase               string       `json:"phase"`
	ReservationDeadline core.Instant `json:"reservation_deadline"`
	OriginalSeats       uint16       `json:"original_seats"`
	ActiveSeats         uint16       `json:"active_seats"`
	ClaimedSeats        uint16       `json:"claimed_seats"`
	Players             []playerWire `json:"players"`
}

type holdWire struct {
	Session  uint32       `json:"session"`
	Player   uint32       `json:"player"`
	Pod      uint32       `json:"pod"`
	Deadline core.Instant `json:"deadline"`
	Open     bool         `json:"open"`
}

type presentationWire struct {
	CapacityLine       string `json:"capacity_line"`
	ReconciliationLine string `json:"reconciliation_line"`
}

// HistoryDivergence is verified journal-to-head evidence for a retained state
// range. It changes only the server-produced reconciliation verdict.
type HistoryDivergence struct {
	Version  uint64
	Sequence uint64
	Capacity uint16
	Issued   uint32
}

type stateEnvelope struct {
	Version      string           `json:"version"`
	Fingerprint  string           `json:"fingerprint"`
	Now          core.Instant     `json:"now"`
	Presentation presentationWire `json:"presentation"`
	Fleets       []fleetWire      `json:"fleets"`
	Pods         []podWire        `json:"pods"`
	Sessions     []sessionWire    `json:"sessions"`
	Holds        []holdWire       `json:"holds"`
}

func makeStateEnvelope(state *core.State) (stateEnvelope, error) {
	return makeStateEnvelopeWithHistoryDivergence(state, nil)
}

func makeStateEnvelopeWithHistoryDivergence(state *core.State, divergence *HistoryDivergence) (stateEnvelope, error) {
	if state == nil {
		return stateEnvelope{}, errors.New("nil state snapshot")
	}
	envelope := stateEnvelope{
		Version:      formatUint64(state.Version()),
		Fingerprint:  formatFingerprint(state.Fingerprint()),
		Now:          state.Now(),
		Presentation: makePresentation(state, divergence),
		Fleets:       []fleetWire{},
		Pods:         []podWire{},
		Sessions:     []sessionWire{},
		Holds:        []holdWire{},
	}
	for _, fleet := range state.Fleets() {
		envelope.Fleets = append(envelope.Fleets, fleetWire{ID: uint32(fleet.ID), Name: fleet.Name})
	}
	for _, pod := range state.Pods() {
		name, ok := state.PodName(pod.ID)
		if !ok {
			return stateEnvelope{}, fmt.Errorf("pod %d has no durable name", uint32(pod.ID))
		}
		envelope.Pods = append(envelope.Pods, podWire{
			ID:                uint32(pod.ID),
			Name:              name,
			Fleet:             uint32(pod.Fleet),
			Capacity:          pod.Capacity,
			Epoch:             uint32(pod.Epoch),
			Node:              pod.NodeID,
			Cordoned:          pod.Cordoned,
			Draining:          pod.Draining,
			HeartbeatDeadline: pod.HeartbeatDeadline,
			DrainDeadline:     pod.DrainDeadline,
			Occupancy: occupancyWire{
				Free:             pod.Occ.Count(core.Free),
				Reserved:         pod.Occ.Count(core.Reserved),
				Occupied:         pod.Occ.Count(core.Occupied),
				HeldForReconnect: pod.Occ.Count(core.HeldForReconnect),
				Draining:         pod.Occ.Count(core.Draining),
			},
		})
	}
	for _, session := range state.Sessions() {
		name, ok := state.SessionName(session.ID)
		if !ok {
			return stateEnvelope{}, fmt.Errorf("session %d has no durable name", uint32(session.ID))
		}
		row := sessionWire{
			ID:                  uint32(session.ID),
			Name:                name,
			Fleet:               uint32(session.Fleet),
			Pod:                 uint32(session.Pod),
			Placed:              session.Placed,
			Phase:               session.Phase.String(),
			ReservationDeadline: session.ReservationDeadline,
			OriginalSeats:       session.OriginalSeats,
			ActiveSeats:         session.ActiveSeats,
			ClaimedSeats:        session.ClaimedSeats,
			Players:             []playerWire{},
		}
		for _, player := range session.Players {
			playerName, found := state.PlayerName(player)
			if !found {
				return stateEnvelope{}, fmt.Errorf("player %d has no durable name", uint32(player))
			}
			row.Players = append(row.Players, playerWire{ID: uint32(player), Name: playerName})
		}
		envelope.Sessions = append(envelope.Sessions, row)
	}
	for _, hold := range state.Holds() {
		envelope.Holds = append(envelope.Holds, holdWire{
			Session:  uint32(hold.Session),
			Player:   uint32(hold.Player),
			Pod:      uint32(hold.Pod),
			Deadline: hold.Deadline,
			Open:     hold.Open,
		})
	}
	return envelope, nil
}

func makePresentation(state *core.State, divergence *HistoryDivergence) presentationWire {
	var capacity uint64
	var free uint64
	var reserved uint64
	var occupied uint64
	var held uint64
	var draining uint64
	for _, pod := range state.Pods() {
		capacity += uint64(pod.Capacity)
		free += uint64(pod.Occ.Count(core.Free))
		reserved += uint64(pod.Occ.Count(core.Reserved))
		occupied += uint64(pod.Occ.Count(core.Occupied))
		held += uint64(pod.Occ.Count(core.HeldForReconnect))
		draining += uint64(pod.Occ.Count(core.Draining))
	}

	partition := "BALANCED"
	if free+reserved+occupied+held+draining != capacity {
		partition = "UNBALANCED"
	}

	var claimed uint64
	for _, session := range state.Sessions() {
		claimed += uint64(session.ClaimedSeats)
	}
	accounted := reserved + occupied + held
	reconciliation := "RECONCILED"
	if claimed != accounted {
		reconciliation = fmt.Sprintf("DIVERGED — %d session seats against %d pod seats", claimed, accounted)
	}

	if divergence != nil && state.Version() >= divergence.Version {
		reconciliation = fmt.Sprintf(
			"DIVERGED at seq %d — %d seats issued against capacity %d",
			divergence.Sequence, divergence.Issued, divergence.Capacity,
		)
	}

	return presentationWire{
		CapacityLine: fmt.Sprintf(
			"%d = %d FREE + %d RSV + %d OCC + %d HELD + %d DRAIN | %s",
			capacity, free, reserved, occupied, held, draining, partition,
		),
		ReconciliationLine: reconciliation,
	}
}

type outcomeWire struct {
	Pod     uint32 `json:"pod"`
	Session uint32 `json:"session"`
	Seats   uint16 `json:"seats"`
	Epoch   uint32 `json:"epoch"`
	Version string `json:"version"`
}

func makeOutcome(outcome core.Outcome) outcomeWire {
	return outcomeWire{
		Pod:     uint32(outcome.Pod),
		Session: uint32(outcome.Session),
		Seats:   outcome.Seats,
		Epoch:   uint32(outcome.Epoch),
		Version: formatUint64(outcome.Version),
	}
}

type rejectionWire struct {
	Reason    string `json:"reason"`
	Pod       uint32 `json:"pod"`
	Fleet     uint32 `json:"fleet"`
	Session   uint32 `json:"session"`
	Player    uint32 `json:"player"`
	Requested uint16 `json:"requested"`
	FreeSeats uint16 `json:"free_seats"`
}

func makeRejection(rejection *core.RejectionError) *rejectionWire {
	if rejection == nil {
		return nil
	}
	return &rejectionWire{
		Reason:    rejection.Reason.String(),
		Pod:       uint32(rejection.Pod),
		Fleet:     uint32(rejection.Fleet),
		Session:   uint32(rejection.Session),
		Player:    uint32(rejection.Player),
		Requested: rejection.Requested,
		FreeSeats: rejection.FreeSeats,
	}
}

type candidateWire struct {
	Pod       uint32         `json:"pod"`
	Remaining uint16         `json:"remaining"`
	NodeFill  uint32         `json:"node_fill"`
	Rejection *rejectionWire `json:"rejection"`
}

type placementWire struct {
	Session uint32   `json:"session"`
	Fleet   uint32   `json:"fleet"`
	Pod     uint32   `json:"pod"`
	Seats   uint16   `json:"seats"`
	Epoch   uint32   `json:"epoch"`
	Players []uint32 `json:"players"`
}

type reclamationWire struct {
	Session   uint32 `json:"session"`
	Player    uint32 `json:"player"`
	HasPlayer bool   `json:"has_player"`
	Pod       uint32 `json:"pod"`
	Seats     uint16 `json:"seats"`
	From      string `json:"from"`
	To        string `json:"to"`
}

type displacementWire struct {
	Session uint32        `json:"session"`
	Seats   uint16        `json:"seats"`
	Reason  rejectionWire `json:"reason"`
}

type podEffectWire struct {
	Pod uint32 `json:"pod"`
}

type effectWire struct {
	Placed       []placementWire    `json:"placed"`
	Replayed     bool               `json:"replayed"`
	Reclaimed    []reclamationWire  `json:"reclaimed"`
	Candidates   []candidateWire    `json:"candidates"`
	Displaced    []displacementWire `json:"displaced"`
	DrainOverdue []podEffectWire    `json:"drain_overdue"`
	Terminate    []podEffectWire    `json:"terminate"`
}

func makeEffect(effect core.Effect) effectWire {
	wire := effectWire{
		Placed:       []placementWire{},
		Replayed:     effect.Replayed,
		Reclaimed:    []reclamationWire{},
		Candidates:   []candidateWire{},
		Displaced:    []displacementWire{},
		DrainOverdue: []podEffectWire{},
		Terminate:    []podEffectWire{},
	}
	for _, placement := range effect.Placed {
		players := make([]uint32, len(placement.Players))
		for index, player := range placement.Players {
			players[index] = uint32(player)
		}
		wire.Placed = append(wire.Placed, placementWire{
			Session: uint32(placement.Session), Fleet: uint32(placement.Fleet), Pod: uint32(placement.Pod),
			Seats: placement.Seats, Epoch: uint32(placement.Epoch), Players: players,
		})
	}
	for _, reclamation := range effect.Reclaimed {
		wire.Reclaimed = append(wire.Reclaimed, reclamationWire{
			Session: uint32(reclamation.Session), Player: uint32(reclamation.Player), HasPlayer: reclamation.HasPlayer,
			Pod: uint32(reclamation.Pod), Seats: reclamation.Seats, From: reclamation.From.String(), To: reclamation.To.String(),
		})
	}
	for _, candidate := range effect.Candidates {
		wire.Candidates = append(wire.Candidates, candidateWire{
			Pod: uint32(candidate.Pod), Remaining: candidate.Remaining, NodeFill: candidate.NodeFill,
			Rejection: makeRejection(candidate.Rejected),
		})
	}
	for _, displacement := range effect.Displaced {
		reason := makeRejection(&displacement.Reason)
		wire.Displaced = append(wire.Displaced, displacementWire{
			Session: uint32(displacement.Session), Seats: displacement.Seats, Reason: *reason,
		})
	}
	for _, pod := range effect.DrainOverdue {
		wire.DrainOverdue = append(wire.DrainOverdue, podEffectWire{Pod: uint32(pod)})
	}
	for _, capability := range effect.Terminate {
		wire.Terminate = append(wire.Terminate, podEffectWire{Pod: uint32(capability.PodID())})
	}
	return wire
}

type submissionResultWire struct {
	Sequence  string         `json:"sequence"`
	Kind      string         `json:"kind"`
	Accepted  bool           `json:"accepted"`
	Replayed  bool           `json:"replayed"`
	Version   string         `json:"version"`
	Outcome   *outcomeWire   `json:"outcome"`
	Effect    effectWire     `json:"effect"`
	Rejection *rejectionWire `json:"rejection"`
}

func makeSubmissionResult(submission engine.Submission, result engine.Result, version uint64) (submissionResultWire, error) {
	wire := submissionResultWire{
		Sequence: formatUint64(submission.Seq),
		Kind:     submission.Cmd.Kind().String(),
		Accepted: result.Outcome != nil,
		Replayed: result.Effect.Replayed,
		Version:  formatUint64(version),
		Effect:   makeEffect(result.Effect),
	}
	if result.Outcome != nil {
		outcome := makeOutcome(*result.Outcome)
		wire.Outcome = &outcome
	}
	if result.Err != nil {
		var rejection *core.RejectionError
		if !errors.As(result.Err, &rejection) {
			return submissionResultWire{}, fmt.Errorf("non-domain result error at sequence %d: %w", submission.Seq, result.Err)
		}
		wire.Rejection = makeRejection(rejection)
	}
	if wire.Accepted == (wire.Rejection != nil) {
		return submissionResultWire{}, fmt.Errorf("inconsistent result at sequence %d", submission.Seq)
	}
	return wire, nil
}

type commandWire struct {
	Kind        string       `json:"kind"`
	Key         string       `json:"key"`
	Pod         uint32       `json:"pod"`
	PodName     string       `json:"pod_name"`
	Fleet       uint32       `json:"fleet"`
	FleetName   string       `json:"fleet_name"`
	Session     uint32       `json:"session"`
	SessionName string       `json:"session_name"`
	Player      uint32       `json:"player"`
	Players     []uint32     `json:"players"`
	PlayerNames []string     `json:"player_names"`
	Seats       uint16       `json:"seats"`
	Capacity    uint16       `json:"capacity"`
	Node        uint32       `json:"node"`
	Epoch       uint32       `json:"epoch"`
	Deadline    core.Instant `json:"deadline"`
	Now         core.Instant `json:"now"`
}

func makeCommand(command core.Command) (commandWire, error) {
	if command == nil {
		return commandWire{}, errors.New("nil command")
	}
	wire := commandWire{Kind: command.Kind().String(), Players: []uint32{}, PlayerNames: []string{}}
	switch command.Kind() {
	case core.KindAllocate:
		value, ok := command.(core.Allocate)
		if !ok {
			return commandWire{}, commandShapeError(command)
		}
		wire.Key = hex.EncodeToString(value.Key[:])
		wire.Session, wire.SessionName, wire.Fleet, wire.Seats, wire.Deadline = uint32(value.Session), value.SessionName, uint32(value.Fleet), value.Seats, value.Deadline
		wire.Players = make([]uint32, len(value.Players))
		for index, player := range value.Players {
			wire.Players[index] = uint32(player)
		}
		wire.PlayerNames = slices.Clone(value.PlayerNames)
	case core.KindConfirm:
		value, ok := command.(core.Confirm)
		if !ok {
			return commandWire{}, commandShapeError(command)
		}
		wire.Session = uint32(value.Session)
	case core.KindRelease:
		value, ok := command.(core.Release)
		if !ok {
			return commandWire{}, commandShapeError(command)
		}
		wire.Session = uint32(value.Session)
	case core.KindDisconnect:
		value, ok := command.(core.Disconnect)
		if !ok {
			return commandWire{}, commandShapeError(command)
		}
		wire.Session, wire.Player, wire.Deadline = uint32(value.Session), uint32(value.Player), value.Deadline
	case core.KindReconnect:
		value, ok := command.(core.Reconnect)
		if !ok {
			return commandWire{}, commandShapeError(command)
		}
		wire.Session, wire.Player = uint32(value.Session), uint32(value.Player)
	case core.KindHeartbeat:
		value, ok := command.(core.Heartbeat)
		if !ok {
			return commandWire{}, commandShapeError(command)
		}
		wire.Pod, wire.Epoch, wire.Deadline = uint32(value.Pod), uint32(value.Epoch), value.Deadline
	case core.KindCordon:
		value, ok := command.(core.Cordon)
		if !ok {
			return commandWire{}, commandShapeError(command)
		}
		wire.Pod = uint32(value.Pod)
	case core.KindUncordon:
		value, ok := command.(core.Uncordon)
		if !ok {
			return commandWire{}, commandShapeError(command)
		}
		wire.Pod = uint32(value.Pod)
	case core.KindDrain:
		value, ok := command.(core.Drain)
		if !ok {
			return commandWire{}, commandShapeError(command)
		}
		wire.Pod, wire.Deadline = uint32(value.Pod), value.Deadline
	case core.KindPodAdd:
		value, ok := command.(core.PodAdd)
		if !ok {
			return commandWire{}, commandShapeError(command)
		}
		wire.Pod, wire.PodName, wire.Fleet, wire.FleetName = uint32(value.Pod), value.PodName, uint32(value.Fleet), value.FleetName
		wire.Capacity, wire.Node = value.Capacity, value.Node
	case core.KindPodCrash:
		value, ok := command.(core.PodCrash)
		if !ok {
			return commandWire{}, commandShapeError(command)
		}
		wire.Pod = uint32(value.Pod)
	case core.KindTick:
		value, ok := command.(core.Tick)
		if !ok {
			return commandWire{}, commandShapeError(command)
		}
		wire.Now = value.Now
	default:
		return commandWire{}, fmt.Errorf("unsupported command kind %s", command.Kind())
	}
	return wire, nil
}

func commandShapeError(command core.Command) error {
	return fmt.Errorf("non-canonical command value for kind %s", command.Kind())
}

func formatUint64(value uint64) string { return strconv.FormatUint(value, 10) }

func formatFingerprint(value uint64) string { return fmt.Sprintf("0x%016x", value) }
