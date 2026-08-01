package core

// Pod is one game-server process with a fixed, partitioned seat capacity.
type Pod struct {
	ID                PodID
	Fleet             FleetID
	Capacity          uint16
	Occ               Occupancy
	Epoch             LeaseEpoch
	Cordoned          bool
	Draining          bool
	NodeID            uint32
	HeartbeatDeadline Instant
	DrainDeadline     Instant
}

// Fleet identifies a compatible group of pods.
type Fleet struct {
	ID   FleetID
	Name string
}

// Evictable is a sealed proof that a draining pod has no live seat claims.
type Evictable interface {
	PodID() PodID
	isEvictable()
}

type evictable struct {
	id PodID
}

// NewEvictable derives a termination capability from a safely drained pod.
func NewEvictable(p Pod) (Evictable, error) {
	if !p.Draining || p.Occ.Count(Occupied) != 0 || p.Occ.Count(Reserved) != 0 || p.Occ.Count(HeldForReconnect) != 0 {
		return nil, &RejectionError{Reason: NotEvictable, Pod: p.ID}
	}

	return evictable{id: p.ID}, nil
}

// PodID returns the pod authorized for termination.
func (e evictable) PodID() PodID {
	return e.id
}

func (evictable) isEvictable() {}
