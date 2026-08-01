package core

import (
	"maps"
	"reflect"
	"testing"
)

func TestCanonicalAllocationIntentSortsAClone(t *testing.T) {
	command := Allocate{
		Session:     3,
		SessionName: "room-three",
		Fleet:       2,
		Seats:       3,
		Players:     []PlayerID{8, 2, 5},
		PlayerNames: []string{"eight", "two", "five"},
	}
	wantInputPlayers := append([]PlayerID(nil), command.Players...)
	wantInputNames := append([]string(nil), command.PlayerNames...)

	intent, err := canonicalAllocationIntent(command)
	if err != nil {
		t.Fatalf("canonicalize: %v", err)
	}
	if want := []PlayerID{2, 5, 8}; !reflect.DeepEqual(intent.Players, want) {
		t.Errorf("players = %v, want %v", intent.Players, want)
	}
	if want := []string{"two", "five", "eight"}; !reflect.DeepEqual(intent.PlayerNames, want) {
		t.Errorf("names = %v, want %v", intent.PlayerNames, want)
	}
	if !reflect.DeepEqual(command.Players, wantInputPlayers) || !reflect.DeepEqual(command.PlayerNames, wantInputNames) {
		t.Fatal("canonicalization mutated command slices")
	}

	command.Players[0] = 99
	command.PlayerNames[0] = "changed"
	if !reflect.DeepEqual(intent.Players, []PlayerID{2, 5, 8}) || !reflect.DeepEqual(intent.PlayerNames, []string{"two", "five", "eight"}) {
		t.Fatal("canonical intent aliases command slices")
	}
}

func TestCanonicalAllocationIntentRejectsInvalidRosters(t *testing.T) {
	cases := []Allocate{
		{SessionName: "room", Seats: 0},
		{SessionName: "room", Seats: 2, Players: []PlayerID{1}, PlayerNames: []string{"one"}},
		{SessionName: "room", Seats: 1, Players: []PlayerID{1}, PlayerNames: nil},
		{SessionName: "room", Seats: 2, Players: []PlayerID{1, 1}, PlayerNames: []string{"one", "one"}},
		{SessionName: "", Seats: 1, Players: []PlayerID{1}, PlayerNames: []string{"one"}},
		{SessionName: "room", Seats: 1, Players: []PlayerID{1}, PlayerNames: []string{""}},
	}
	for i, command := range cases {
		if _, err := canonicalAllocationIntent(command); rejectionReason(err) != InvalidRequest {
			t.Errorf("case %d error = %v, want InvalidRequest", i, err)
		}
	}
}

func TestStateAccessorsAndCloneDoNotExposeBackingStorage(t *testing.T) {
	state := &State{
		pods:         []Pod{{ID: 0, Capacity: 2, Occ: newOccupancy(2)}},
		podNames:     []string{"pod-zero"},
		fleets:       []Fleet{{ID: 0, Name: "fleet-zero"}},
		sessionNames: []string{"session-zero"},
		playerNames:  []string{"player-zero"},
		sessions:     []Session{{ID: 0, Players: []PlayerID{0}}},
		holds:        []Hold{{Session: 0, Player: 0, Open: true}},
	}

	pods := state.Pods()
	fleets := state.Fleets()
	sessions := state.Sessions()
	holds := state.Holds()
	pods[0].Capacity = 99
	fleets[0].Name = "changed"
	sessions[0].Players[0] = 99
	holds[0].Open = false
	if state.pods[0].Capacity != 2 || state.fleets[0].Name != "fleet-zero" || state.sessions[0].Players[0] != 0 || !state.holds[0].Open {
		t.Fatal("an accessor exposed state backing storage")
	}

}

func TestIdempotencyRepresentationsStaySortedAndIsolated(t *testing.T) {
	state := &State{}
	entryHigh := testIdempotencyEntry(9, 9)
	entryLow := testIdempotencyEntry(1, 1)
	afterHigh := state.withIdempotency(entryHigh)
	afterBoth := afterHigh.withIdempotency(entryLow)

	if len(state.idemLog) != 0 || len(afterHigh.idemLog) != 1 {
		t.Fatal("idempotency insertion mutated an earlier state")
	}
	if len(afterHigh.idem) != 1 {
		t.Fatalf("earlier idempotency cache length = %d, want 1", len(afterHigh.idem))
	}
	if _, ok := afterHigh.idem[entryLow.Key]; ok {
		t.Fatal("second insertion mutated the earlier idempotency cache")
	}
	if afterBoth.idemLog[0].Key != entryLow.Key || afterBoth.idemLog[1].Key != entryHigh.Key {
		t.Fatalf("idempotency log is not key-sorted: %v", afterBoth.idemLog)
	}

	got, ok := afterBoth.lookupIdempotency(entryHigh.Key)
	if !ok || got.Outcome != entryHigh.Outcome || !reflect.DeepEqual(got.Intent, entryHigh.Intent) {
		t.Fatalf("lookup = %#v, %v", got, ok)
	}
	got.Intent.Players[0] = 44
	if afterBoth.idemLog[1].Intent.Players[0] != entryHigh.Intent.Players[0] {
		t.Fatal("idempotency lookup exposed canonical log storage")
	}

	entryHigh.Intent.Players[0] = 55
	if afterBoth.idemLog[1].Intent.Players[0] == 55 {
		t.Fatal("idempotency insertion retained caller storage")
	}

	replacement := testIdempotencyEntry(9, 7)
	replacement.Outcome.Version = 88
	replaced := afterBoth.withIdempotency(replacement)
	gotReplacement, ok := replaced.lookupIdempotency(replacement.Key)
	if !ok || gotReplacement.Outcome != replacement.Outcome || !reflect.DeepEqual(gotReplacement.Intent, replacement.Intent) {
		t.Fatalf("replacement lookup = %#v, %v", gotReplacement, ok)
	}
	if afterBoth.idem[entryHigh.Key] != entryHigh.Outcome || afterBoth.idemLog[1].Outcome != entryHigh.Outcome {
		t.Fatal("same-key replacement mutated the earlier state")
	}
}

func TestIdempotencyCacheCannotContainUnloggedKey(t *testing.T) {
	state := &State{
		fleets:       []Fleet{{ID: 0, Name: "fleet-zero"}},
		sessionNames: []string{"room"},
		playerNames:  []string{"player"},
	}
	entry := testIdempotencyEntry(1, 0)
	entry.Intent.Fleet = 0
	entry.Intent.Deadline = 1
	state = state.withIdempotency(entry)
	if err := validateState(state); err != nil {
		t.Fatalf("valid idempotency state: %v", err)
	}
	corrupt := state.shallowClone()
	corrupt.idem = maps.Clone(state.idem)
	corrupt.idem[keyFor(2)] = Outcome{}
	if err := validateState(corrupt); rejectionReason(err) != InvalidTransition {
		t.Fatalf("cache-only key validation error = %v, want InvalidTransition", err)
	}
}

func testIdempotencyEntry(firstByte byte, session SessionID) IdempotencyEntry {
	var key IdempotencyKey
	key[0] = firstByte
	return IdempotencyEntry{
		Key: key,
		Intent: AllocationIntent{
			Session:     session,
			SessionName: "room",
			Seats:       1,
			Players:     []PlayerID{PlayerID(session)},
			PlayerNames: []string{"player"},
		},
		Outcome: Outcome{Session: session, Seats: 1},
	}
}
