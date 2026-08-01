package core

import "testing"

func TestEveryCommandHasAcceptedPath(t *testing.T) {
	state := &State{}
	commands := []Command{
		PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 4, Node: 7},
		Heartbeat{Pod: 0, Epoch: 1, Deadline: 20},
		Allocate{Key: keyFor(1), Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 1, Players: []PlayerID{0}, PlayerNames: []string{"player-zero"}, Deadline: 10},
		Confirm{Session: 0},
		Disconnect{Session: 0, Player: 0, Deadline: 8},
		Reconnect{Session: 0, Player: 0},
		Cordon{Pod: 0},
		Uncordon{Pod: 0},
		Release{Session: 0},
		Drain{Pod: 0, Deadline: 15},
		PodCrash{Pod: 0},
		Tick{Now: 1},
	}
	for index, command := range commands {
		previousVersion := state.Version()
		next, outcome, _, err := state.Apply(command)
		if err != nil {
			t.Fatalf("command %d (%s): %v", index, command.Kind(), err)
		}
		if next == state {
			t.Errorf("command %d (%s) returned the receiver", index, command.Kind())
		}
		if next.Version() != previousVersion+1 {
			t.Errorf("command %d (%s) version = %d, want %d", index, command.Kind(), next.Version(), previousVersion+1)
		}
		if outcome.Version != next.Version() {
			t.Errorf("command %d (%s) outcome version = %d, state version = %d", index, command.Kind(), outcome.Version, next.Version())
		}
		state = next
	}
	if got := state.pods[0].Epoch; got != 2 {
		t.Fatalf("crash epoch = %s, want 2", got)
	}
}

func TestEveryCommandHasRejectedPath(t *testing.T) {
	seed := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 2})
	draining := mustApply(t, seed, Drain{Pod: 0, Deadline: 5})
	cases := []struct {
		state   *State
		command Command
		reason  Reason
	}{
		{state: &State{}, command: Allocate{SessionName: "room"}, reason: InvalidRequest},
		{state: &State{}, command: Confirm{Session: 9}, reason: UnknownSession},
		{state: &State{}, command: Release{Session: 9}, reason: UnknownSession},
		{state: &State{}, command: Disconnect{Session: 9, Deadline: 1}, reason: UnknownSession},
		{state: &State{}, command: Reconnect{Session: 9}, reason: UnknownSession},
		{state: seed, command: Heartbeat{Pod: 0, Epoch: 9, Deadline: 1}, reason: StaleEpoch},
		{state: &State{}, command: Cordon{Pod: 9}, reason: UnknownPod},
		{state: draining, command: Uncordon{Pod: 0}, reason: PodDraining},
		{state: seed, command: Drain{Pod: 0, Deadline: 0}, reason: InvalidRequest},
		{state: &State{}, command: PodAdd{Capacity: 0}, reason: InvalidRequest},
		{state: &State{}, command: PodCrash{Pod: 9}, reason: UnknownPod},
		{state: seed, command: Tick{Now: -1}, reason: InvalidRequest},
	}
	for index, test := range cases {
		version := test.state.Version()
		next, outcome, _, err := test.state.Apply(test.command)
		if next != test.state {
			t.Errorf("case %d (%s) returned a different state", index, test.command.Kind())
		}
		if outcome != (Outcome{}) {
			t.Errorf("case %d (%s) outcome = %#v, want zero", index, test.command.Kind(), outcome)
		}
		if rejectionReason(err) != test.reason {
			t.Errorf("case %d (%s) error = %v, want %s", index, test.command.Kind(), err, test.reason)
		}
		if test.state.Version() != version {
			t.Errorf("case %d (%s) changed receiver version", index, test.command.Kind())
		}
	}
}

func TestAllocationReplayIsByteIdenticalAndConsumesNothing(t *testing.T) {
	state := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 4})
	command := Allocate{
		Key:         keyFor(1),
		Session:     0,
		SessionName: "room-zero",
		Fleet:       0,
		Seats:       2,
		Players:     []PlayerID{1, 0},
		PlayerNames: []string{"player-one", "player-zero"},
		Deadline:    10,
	}
	allocated, originalOutcome, originalEffect, err := state.Apply(command)
	if err != nil {
		t.Fatal(err)
	}
	freeBefore := allocated.pods[0].Occ.Free()
	versionBefore := allocated.Version()
	reordered := command
	reordered.Players = []PlayerID{0, 1}
	reordered.PlayerNames = []string{"player-zero", "player-one"}
	replayed, replayOutcome, replayEffect, err := allocated.Apply(reordered)
	if err != nil {
		t.Fatal(err)
	}
	if replayOutcome != originalOutcome {
		t.Fatalf("replay outcome = %#v, want byte-identical %#v", replayOutcome, originalOutcome)
	}
	if !replayEffect.Replayed || originalEffect.Replayed {
		t.Fatalf("replay flags: original=%v replay=%v", originalEffect.Replayed, replayEffect.Replayed)
	}
	if replayed.Version() != versionBefore+1 || replayOutcome.Version != versionBefore {
		t.Fatalf("versions: state=%d outcome=%d previous=%d", replayed.Version(), replayOutcome.Version, versionBefore)
	}
	if replayed.pods[0].Occ.Free() != freeBefore {
		t.Fatal("replay consumed capacity")
	}

	conflict := command
	conflict.Deadline++
	conflictState, conflictOutcome, _, err := replayed.Apply(conflict)
	if conflictState != replayed || conflictOutcome != (Outcome{}) || rejectionReason(err) != IdempotencyConflict {
		t.Fatalf("conflict result = state:%p outcome:%#v error:%v", conflictState, conflictOutcome, err)
	}
	if replayed.Version() != versionBefore+1 {
		t.Fatal("idempotency conflict consumed a version")
	}
}

func TestRejectedAllocationKeyCanLaterSucceed(t *testing.T) {
	state := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 2})
	state = mustApply(t, state, Cordon{Pod: 0})
	command := Allocate{Key: keyFor(7), Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 1, Players: []PlayerID{0}, PlayerNames: []string{"player-zero"}, Deadline: 5}
	rejected, _, effect, err := state.Apply(command)
	if rejected != state || rejectionReason(err) != PodCordoned || len(effect.Candidates) != 1 || effect.Candidates[0].Rejected == nil {
		t.Fatalf("cordoned allocation = state:%p effect:%#v error:%v", rejected, effect, err)
	}
	if _, ok := state.lookupIdempotency(command.Key); ok {
		t.Fatal("rejected key was memoized")
	}
	state = mustApply(t, state, Uncordon{Pod: 0})
	accepted, _, _, err := state.Apply(command)
	if err != nil {
		t.Fatalf("retry after uncordon: %v", err)
	}
	if _, ok := accepted.lookupIdempotency(command.Key); !ok {
		t.Fatal("accepted retry was not memoized")
	}
}

func TestAllocationValidationAndIdentityConflicts(t *testing.T) {
	state := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 4})
	invalid := []Allocate{
		{Key: keyFor(1), Session: 0, SessionName: "room", Fleet: 0, Seats: 1, Players: []PlayerID{0}, PlayerNames: []string{"player"}, Deadline: 0},
		{Key: keyFor(2), Session: 0, SessionName: "room", Fleet: 0, Seats: 2, Players: []PlayerID{0}, PlayerNames: []string{"player"}, Deadline: 1},
		{Key: keyFor(3), Session: 0, SessionName: "room", Fleet: 0, Seats: 1, Players: []PlayerID{0}, PlayerNames: nil, Deadline: 1},
		{Key: keyFor(4), Session: 0, SessionName: "room", Fleet: 0, Seats: 2, Players: []PlayerID{0, 0}, PlayerNames: []string{"player", "player"}, Deadline: 1},
		{Key: keyFor(5), Session: 0, SessionName: "", Fleet: 0, Seats: 1, Players: []PlayerID{0}, PlayerNames: []string{"player"}, Deadline: 1},
		{Key: keyFor(6), Session: 0, SessionName: "room", Fleet: 9, Seats: 1, Players: []PlayerID{0}, PlayerNames: []string{"player"}, Deadline: 1},
		{Key: keyFor(7), Session: 0, SessionName: "room", Fleet: 0, Seats: 1, Players: []PlayerID{2}, PlayerNames: []string{"player"}, Deadline: 1},
		{Key: keyFor(11), Session: 2, SessionName: "room-two", Fleet: 0, Seats: 1, Players: []PlayerID{0}, PlayerNames: []string{"player"}, Deadline: 1},
	}
	for index, command := range invalid {
		next, _, _, err := state.Apply(command)
		if next != state || rejectionReason(err) != InvalidRequest {
			t.Errorf("invalid allocation %d: state=%p error=%v", index, next, err)
		}
	}

	first := Allocate{Key: keyFor(8), Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 1, Players: []PlayerID{0}, PlayerNames: []string{"player-zero"}, Deadline: 2}
	state = mustApply(t, state, first)
	state = mustApply(t, state, Release{Session: 0})
	conflicting := []Allocate{
		{Key: keyFor(9), Session: 0, SessionName: "changed", Fleet: 0, Seats: 1, Players: []PlayerID{0}, PlayerNames: []string{"player-zero"}, Deadline: 2},
		{Key: keyFor(10), Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 1, Players: []PlayerID{0}, PlayerNames: []string{"changed"}, Deadline: 2},
	}
	for index, command := range conflicting {
		next, _, _, err := state.Apply(command)
		if next != state || rejectionReason(err) != InvalidRequest {
			t.Errorf("identity conflict %d: state=%p error=%v", index, next, err)
		}
	}

	podConflicts := []PodAdd{
		{Pod: 0, PodName: "changed", Fleet: 0, FleetName: "fleet-zero", Capacity: 4},
		{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "changed", Capacity: 4},
		{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 3},
		{Pod: 2, PodName: "pod-two", Fleet: 0, FleetName: "fleet-zero", Capacity: 4},
		{Pod: 1, PodName: "pod-one", Fleet: 2, FleetName: "fleet-two", Capacity: 4},
	}
	for index, command := range podConflicts {
		next, _, _, err := state.Apply(command)
		if next != state || rejectionReason(err) != InvalidRequest {
			t.Errorf("pod conflict %d: state=%p error=%v", index, next, err)
		}
	}
}

func TestInvalidDeadlinesAndKnownInvalidTransitions(t *testing.T) {
	state := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 2})
	if next, _, _, err := state.Apply(Heartbeat{Pod: 0, Epoch: 1, Deadline: 0}); next != state || rejectionReason(err) != InvalidRequest {
		t.Fatalf("invalid heartbeat deadline = state:%p error:%v", next, err)
	}
	state = mustApply(t, state, Allocate{
		Key: keyFor(1), Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 1,
		Players: []PlayerID{0}, PlayerNames: []string{"player-zero"}, Deadline: 5,
	})
	if next, _, _, err := state.Apply(Disconnect{Session: 0, Player: 0, Deadline: 4}); next != state || rejectionReason(err) != InvalidTransition {
		t.Fatalf("disconnect before confirm = state:%p error:%v", next, err)
	}
	state = mustApply(t, state, Confirm{Session: 0})
	if next, _, _, err := state.Apply(Confirm{Session: 0}); next != state || rejectionReason(err) != InvalidTransition {
		t.Fatalf("double confirm = state:%p error:%v", next, err)
	}
	if next, _, _, err := state.Apply(Disconnect{Session: 0, Player: 0, Deadline: 0}); next != state || rejectionReason(err) != InvalidRequest {
		t.Fatalf("invalid disconnect deadline = state:%p error:%v", next, err)
	}
	if next, _, _, err := state.Apply(Reconnect{Session: 0, Player: 0}); next != state || rejectionReason(err) != InvalidTransition {
		t.Fatalf("reconnect without hold = state:%p error:%v", next, err)
	}
	state = mustApply(t, state, Disconnect{Session: 0, Player: 0, Deadline: 4})
	if next, _, _, err := state.Apply(Disconnect{Session: 0, Player: 0, Deadline: 4}); next != state || rejectionReason(err) != InvalidTransition {
		t.Fatalf("duplicate disconnect = state:%p error:%v", next, err)
	}
}

func TestIdempotencyConflictsCoverEveryCanonicalIntentField(t *testing.T) {
	state := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 4})
	original := Allocate{
		Key: keyFor(1), Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 2,
		Players: []PlayerID{0, 1}, PlayerNames: []string{"player-zero", "player-one"}, Deadline: 5,
	}
	state = mustApply(t, state, original)
	conflicts := []Allocate{
		{Key: original.Key, Session: 1, SessionName: "room-zero", Fleet: 0, Seats: 2, Players: original.Players, PlayerNames: original.PlayerNames, Deadline: 5},
		{Key: original.Key, Session: 0, SessionName: "changed", Fleet: 0, Seats: 2, Players: original.Players, PlayerNames: original.PlayerNames, Deadline: 5},
		{Key: original.Key, Session: 0, SessionName: "room-zero", Fleet: 1, Seats: 2, Players: original.Players, PlayerNames: original.PlayerNames, Deadline: 5},
		{Key: original.Key, Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 1, Players: []PlayerID{0}, PlayerNames: []string{"player-zero"}, Deadline: 5},
		{Key: original.Key, Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 2, Players: []PlayerID{0, 2}, PlayerNames: []string{"player-zero", "player-two"}, Deadline: 5},
		{Key: original.Key, Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 2, Players: original.Players, PlayerNames: []string{"player-zero", "changed"}, Deadline: 5},
		{Key: original.Key, Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 2, Players: original.Players, PlayerNames: original.PlayerNames, Deadline: 6},
	}
	for index, command := range conflicts {
		version := state.Version()
		next, outcome, _, err := state.Apply(command)
		if next != state || outcome != (Outcome{}) || rejectionReason(err) != IdempotencyConflict || state.Version() != version {
			t.Errorf("conflict %d = state:%p outcome:%#v error:%v version:%d", index, next, outcome, err, state.Version())
		}
	}
}

func TestCommitCagesRejectCorruptTransitions(t *testing.T) {
	valid := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 2})
	brokenPartition := valid.shallowClone()
	brokenPartition.pods = slicesClonePods(valid.pods)
	brokenPartition.pods[0].Occ.n[Free]--
	next, outcome, _, err := brokenPartition.Apply(Tick{Now: 0})
	if next != brokenPartition || outcome != (Outcome{}) || rejectionReason(err) != InvalidTransition {
		t.Fatalf("partition cage = state:%p outcome:%#v error:%v", next, outcome, err)
	}

	brokenReconciliation := valid.shallowClone()
	brokenReconciliation.sessionNames = []string{"room-zero"}
	brokenReconciliation.playerNames = []string{"player-zero"}
	brokenReconciliation.sessions = []Session{{
		ID: 0, Fleet: 0, Pod: 0, Placed: true, Phase: InPlay,
		OriginalSeats: 1, ActiveSeats: 1, ClaimedSeats: 1, Players: []PlayerID{0},
	}}
	next, outcome, _, err = brokenReconciliation.Apply(Tick{Now: 0})
	if next != brokenReconciliation || outcome != (Outcome{}) || rejectionReason(err) != InvalidTransition {
		t.Fatalf("reconciliation cage = state:%p outcome:%#v error:%v", next, outcome, err)
	}
}

func TestPlacementEffectDoesNotAliasStateRoster(t *testing.T) {
	state := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 2})
	next, _, effect, err := state.Apply(Allocate{Key: keyFor(1), Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 1, Players: []PlayerID{0}, PlayerNames: []string{"player-zero"}, Deadline: 2})
	if err != nil {
		t.Fatal(err)
	}
	effect.Placed[0].Players[0] = 99
	if got := next.sessions[0].Players[0]; got != 0 {
		t.Fatalf("effect mutation changed state roster to %s", got)
	}
}

func mustApply(t *testing.T, state *State, command Command) *State {
	t.Helper()
	next, _, _, err := state.Apply(command)
	if err != nil {
		t.Fatalf("apply %s: %v", command.Kind(), err)
	}
	return next
}

func keyFor(value byte) IdempotencyKey {
	var key IdempotencyKey
	key[0] = value
	return key
}

func slicesClonePods(pods []Pod) []Pod {
	return append([]Pod(nil), pods...)
}
