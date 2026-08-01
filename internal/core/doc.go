// Package core contains berth's deterministic, I/O-free domain model.
//
// State transitions in this package conserve seat capacity, publish immutable snapshots, and depend
// only on command data supplied by callers. The package owns no clock, goroutine, filesystem, or
// network boundary.
package core
