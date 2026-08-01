package core

import (
	"cmp"
	"slices"
)

// Candidate is one pod's complete placement comparison record.
type Candidate struct {
	Pod       PodID
	Remaining uint16
	NodeFill  uint32
	Rejected  *RejectionError
}

// Order compares placement candidates using the domain's deterministic total order.
func Order(a, b Candidate) int {
	return cmp.Or(
		compareEligibility(a, b),
		cmp.Compare(a.Remaining, b.Remaining),
		cmp.Compare(b.NodeFill, a.NodeFill),
		cmp.Compare(a.Pod, b.Pod),
	)
}

func compareEligibility(a, b Candidate) int {
	aEligible := a.Rejected == nil
	bEligible := b.Rejected == nil
	if aEligible == bEligible {
		return 0
	}
	if aEligible {
		return -1
	}

	return 1
}

func (s *State) placementCandidates(fleet FleetID, session SessionID, requested uint16) []Candidate {
	candidates := make([]Candidate, 0, len(s.pods))
	for _, pod := range s.pods {
		if pod.Fleet != fleet {
			continue
		}

		candidate := Candidate{
			Pod:       pod.ID,
			Remaining: pod.Occ.Free(),
			NodeFill:  s.nodeFill(pod.NodeID),
		}
		switch {
		case pod.Cordoned:
			candidate.Rejected = candidateRejection(PodCordoned, pod, fleet, session, requested)
		case pod.Draining:
			candidate.Rejected = candidateRejection(PodDraining, pod, fleet, session, requested)
		case pod.Occ.Free() < requested:
			candidate.Rejected = candidateRejection(CapacityExhausted, pod, fleet, session, requested)
		}
		candidates = append(candidates, candidate)
	}
	slices.SortFunc(candidates, Order)
	return candidates
}

func (s *State) nodeFill(nodeID uint32) uint32 {
	var fill uint32
	for _, pod := range s.pods {
		if pod.NodeID != nodeID {
			continue
		}
		fill += uint32(pod.Occ.Count(Reserved))
		fill += uint32(pod.Occ.Count(Occupied))
		fill += uint32(pod.Occ.Count(HeldForReconnect))
	}

	return fill
}

func candidateRejection(reason Reason, pod Pod, fleet FleetID, session SessionID, requested uint16) *RejectionError {
	return &RejectionError{
		Reason:    reason,
		Pod:       pod.ID,
		Fleet:     fleet,
		Session:   session,
		Requested: requested,
		FreeSeats: pod.Occ.Free(),
	}
}
