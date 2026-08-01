package core

import (
	"maps"
	"slices"
	"testing"
)

func TestSnapshotsAreFrozen(t *testing.T) {
	states := []*State{{}}
	fingerprints := []uint64{states[0].Fingerprint()}
	commands := []Command{
		PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 2},
		Allocate{Key: keyFor(1), Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 2, Players: []PlayerID{0, 1}, PlayerNames: []string{"player-zero", "player-one"}, Deadline: 10},
		Confirm{Session: 0},
		Disconnect{Session: 0, Player: 0, Deadline: 5},
		Tick{Now: 5},
		Release{Session: 0},
	}
	for _, command := range commands {
		next := mustApply(t, states[len(states)-1], command)
		states = append(states, next)
		fingerprints = append(fingerprints, next.Fingerprint())
	}
	for index, state := range states {
		if got := state.Fingerprint(); got != fingerprints[index] {
			t.Errorf("snapshot %d fingerprint changed from %#x to %#x", index, fingerprints[index], got)
		}
	}
}

func TestFingerprintIsIndependentOfIdempotencyConstructionOrder(t *testing.T) {
	base := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 2})
	base = base.shallowClone()
	base.sessionNames = []string{"room-zero", "room-one"}
	base.playerNames = []string{"player-zero", "player-one"}
	base.version = 9
	base.now = 4
	low := testIdempotencyEntry(1, 0)
	low.Intent = AllocationIntent{
		Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 1,
		Players: []PlayerID{0}, PlayerNames: []string{"player-zero"}, Deadline: 10,
	}
	low.Outcome = Outcome{Pod: 0, Session: 0, Seats: 1, Epoch: 1, Version: 2}
	high := testIdempotencyEntry(9, 1)
	high.Intent = AllocationIntent{
		Session: 1, SessionName: "room-one", Fleet: 0, Seats: 1,
		Players: []PlayerID{1}, PlayerNames: []string{"player-one"}, Deadline: 11,
	}
	high.Outcome = Outcome{Pod: 0, Session: 1, Seats: 1, Epoch: 1, Version: 3}

	forward := base.withIdempotency(low).withIdempotency(high)
	reverse := base.withIdempotency(high).withIdempotency(low)
	if err := validateState(forward); err != nil {
		t.Fatalf("forward state is invalid: %v", err)
	}
	if err := validateState(reverse); err != nil {
		t.Fatalf("reverse state is invalid: %v", err)
	}
	if forward.Fingerprint() != reverse.Fingerprint() {
		t.Fatalf("construction order changed fingerprint: %#x vs %#x", forward.Fingerprint(), reverse.Fingerprint())
	}
}

func TestFingerprintIncludesPodsSessionsHoldsAndIdempotencyOutcomes(t *testing.T) {
	base := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 2})
	podChanged := base.shallowClone()
	podChanged.pods = slices.Clone(base.pods)
	podChanged.pods[0].Cordoned = true
	if podChanged.Fingerprint() == base.Fingerprint() {
		t.Fatal("pod change did not change fingerprint")
	}

	allocated := mustApply(t, base, Allocate{
		Key: keyFor(1), Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 1,
		Players: []PlayerID{0}, PlayerNames: []string{"player-zero"}, Deadline: 5,
	})
	sessionChanged := allocated.shallowClone()
	sessionChanged.sessions = slices.Clone(allocated.sessions)
	sessionChanged.sessions[0].ReservationDeadline++
	if sessionChanged.Fingerprint() == allocated.Fingerprint() {
		t.Fatal("session change did not change fingerprint")
	}

	confirmed := mustApply(t, allocated, Confirm{Session: 0})
	held := mustApply(t, confirmed, Disconnect{Session: 0, Player: 0, Deadline: 4})
	holdChanged := held.shallowClone()
	holdChanged.holds = slices.Clone(held.holds)
	holdChanged.holds[0].Deadline++
	if holdChanged.Fingerprint() == held.Fingerprint() {
		t.Fatal("hold change did not change fingerprint")
	}

	idemChanged := allocated.shallowClone()
	idemChanged.idem = maps.Clone(allocated.idem)
	idemChanged.idemLog = cloneIdempotencyEntries(allocated.idemLog)
	entry := &idemChanged.idemLog[0]
	entry.Outcome.Version--
	idemChanged.idem[entry.Key] = entry.Outcome
	if err := validateState(idemChanged); err != nil {
		t.Fatalf("idempotency outcome fixture is invalid: %v", err)
	}
	if idemChanged.Fingerprint() == allocated.Fingerprint() {
		t.Fatal("idempotency outcome change did not change fingerprint")
	}
}

func TestFingerprintIncludesBehavioralState(t *testing.T) {
	base := &State{}
	baseFingerprint := base.Fingerprint()
	changedTime := base.shallowClone()
	changedTime.now = 1
	changedVersion := base.shallowClone()
	changedVersion.version = 1
	changedName := base.shallowClone()
	changedName.playerNames = []string{"player-zero"}
	for index, changed := range []*State{changedTime, changedVersion, changedName} {
		if changed.Fingerprint() == baseFingerprint {
			t.Errorf("behavioral change %d did not change fingerprint", index)
		}
	}
}
