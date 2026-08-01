package core

import "testing"

func TestCandidateOrderIsTotal(t *testing.T) {
	rejected := &RejectionError{Reason: CapacityExhausted}
	candidates := []Candidate{
		{Pod: 0, Remaining: 4, NodeFill: 10},
		{Pod: 1, Remaining: 4, NodeFill: 10},
		{Pod: 2, Remaining: 4, NodeFill: 11},
		{Pod: 3, Remaining: 5, NodeFill: 11},
		{Pod: 4, Remaining: 1, NodeFill: 99, Rejected: rejected},
		{Pod: 5, Remaining: 1, NodeFill: 99, Rejected: rejected},
	}

	for i := range candidates {
		for j := range candidates {
			ab := sign(Order(candidates[i], candidates[j]))
			ba := sign(Order(candidates[j], candidates[i]))
			if ab != -ba {
				t.Fatalf("antisymmetry failed for %d,%d: %d vs %d", i, j, ab, ba)
			}
			if i != j && candidates[i].Pod != candidates[j].Pod && ab == 0 {
				t.Fatalf("distinct pods %s and %s tied", candidates[i].Pod, candidates[j].Pod)
			}
		}
	}

	for i := range candidates {
		for j := range candidates {
			for k := range candidates {
				if Order(candidates[i], candidates[j]) < 0 && Order(candidates[j], candidates[k]) < 0 && Order(candidates[i], candidates[k]) >= 0 {
					t.Fatalf("transitivity failed for %d,%d,%d", i, j, k)
				}
			}
		}
	}
}

func TestCandidateOrderUsesEveryKeyInContractOrder(t *testing.T) {
	rejected := &RejectionError{Reason: CapacityExhausted}
	comparisons := []struct {
		name string
		a    Candidate
		b    Candidate
	}{
		{
			name: "eligible before rejected",
			a:    Candidate{Pod: 8, Remaining: 99, Rejected: nil},
			b:    Candidate{Pod: 0, Remaining: 1, NodeFill: 999, Rejected: rejected},
		},
		{
			name: "remaining ascending",
			a:    Candidate{Pod: 8, Remaining: 3},
			b:    Candidate{Pod: 0, Remaining: 4, NodeFill: 999},
		},
		{
			name: "node fill descending",
			a:    Candidate{Pod: 8, Remaining: 4, NodeFill: 10},
			b:    Candidate{Pod: 0, Remaining: 4, NodeFill: 9},
		},
		{
			name: "pod id ascending",
			a:    Candidate{Pod: 3, Remaining: 4, NodeFill: 10},
			b:    Candidate{Pod: 4, Remaining: 4, NodeFill: 10},
		},
	}
	for _, comparison := range comparisons {
		if got := Order(comparison.a, comparison.b); got >= 0 {
			t.Errorf("%s: Order(a, b) = %d, want negative", comparison.name, got)
		}
	}
}

func TestPlacementCandidatesIncludeTypedLosersAndNodeFill(t *testing.T) {
	pods := []Pod{
		podWith(0, 0, 0, 8, 4, false, false),
		podWith(1, 0, 1, 8, 0, true, false),
		podWith(2, 0, 0, 8, 7, false, false),
		podWith(3, 0, 2, 8, 0, false, true),
		podWith(4, 1, 0, 8, 3, false, false),
	}
	state := &State{pods: pods}
	candidates := state.placementCandidates(0, 6, 2)
	if len(candidates) != 4 {
		t.Fatalf("candidate count = %d, want 4", len(candidates))
	}
	if candidates[0].Pod != 0 || candidates[0].Rejected != nil {
		t.Fatalf("winner = %#v, want eligible pod 0", candidates[0])
	}
	if candidates[0].NodeFill != 14 {
		t.Errorf("node fill = %d, want 14 including the other fleet", candidates[0].NodeFill)
	}

	wantReasons := map[PodID]Reason{
		1: PodCordoned,
		2: CapacityExhausted,
		3: PodDraining,
	}
	for _, candidate := range candidates[1:] {
		want, ok := wantReasons[candidate.Pod]
		if !ok {
			t.Fatalf("unexpected candidate pod %s", candidate.Pod)
		}
		if candidate.Rejected == nil || candidate.Rejected.Reason != want {
			t.Errorf("pod %s rejection = %#v, want %s", candidate.Pod, candidate.Rejected, want)
		}
		if candidate.Rejected != nil && candidate.Rejected.FreeSeats != candidate.Remaining {
			t.Errorf("pod %s diagnostic free = %d, remaining = %d", candidate.Pod, candidate.Rejected.FreeSeats, candidate.Remaining)
		}
		if candidate.Rejected != nil && candidate.Rejected.Session != 6 {
			t.Errorf("pod %s diagnostic session = %s, want 6", candidate.Pod, candidate.Rejected.Session)
		}
	}
}

func podWith(id PodID, fleet FleetID, node uint32, capacity, claimed uint16, cordoned, draining bool) Pod {
	pod := Pod{ID: id, Fleet: fleet, NodeID: node, Capacity: capacity, Occ: newOccupancy(capacity), Cordoned: cordoned, Draining: draining}
	if claimed != 0 {
		if err := pod.Occ.transfer(Free, Occupied, claimed); err != nil {
			panic(err)
		}
	}
	if draining {
		if err := pod.Occ.transfer(Free, Draining, pod.Occ.Free()); err != nil {
			panic(err)
		}
	}
	return pod
}

func sign(value int) int {
	switch {
	case value < 0:
		return -1
	case value > 0:
		return 1
	default:
		return 0
	}
}
