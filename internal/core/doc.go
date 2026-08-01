// Package core contains berth's deterministic, I/O-free domain model.
//
// State transitions in this package conserve seat capacity, publish immutable snapshots, and depend
// only on command data supplied by callers. The package owns no clock, goroutine, filesystem, or
// network boundary.
package core

// These assertions keep private contract signatures and sealed implementations checked alongside
// their transition implementations.
var (
	_ Evictable = evictable{}

	_ = newOccupancy
	_ = (*Occupancy).transfer
	_ = kindDispatch
	_ = canonicalAllocationIntent
	_ = (*State).lookupIdempotency
	_ = (*State).withIdempotency
	_ = (*State).sweepLeases
)
