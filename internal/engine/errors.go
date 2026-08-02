package engine

import (
	"errors"
	"fmt"
)

var (
	// ErrInvalidConfig reports a constructor configuration outside the frozen contract.
	ErrInvalidConfig = errors.New("invalid engine config")
	// ErrClosed reports admission attempted after shutdown linearized.
	ErrClosed = errors.New("engine closed")
	// ErrInvalidSubmission reports a nil context or non-canonical command value.
	ErrInvalidSubmission = errors.New("invalid submission")
	// ErrSequenceBehind reports a sequence below the next expected sequence.
	ErrSequenceBehind = errors.New("sequence behind expected")
	// ErrSequenceDuplicate reports byte-identical reuse of a sequence.
	ErrSequenceDuplicate = errors.New("duplicate sequence")
	// ErrSequenceConflict reports unequal command reuse of a sequence.
	ErrSequenceConflict = errors.New("conflicting sequence")
	// ErrReorderWindow reports a sequence outside the bounded pending window.
	ErrReorderWindow = errors.New("sequence outside reorder window")
	// ErrSequenceExhausted reports that no later uint64 sequence exists.
	ErrSequenceExhausted = errors.New("sequence exhausted")
	// ErrSequenceGap reports unresolved future work at shutdown.
	ErrSequenceGap = errors.New("sequence gap at shutdown")
	// ErrJournal reports failure at the append/sync commit boundary.
	ErrJournal = errors.New("journal commit failed")
)

// SequenceError carries the offending and expected transport sequences.
type SequenceError struct {
	Seq      uint64
	Expected uint64
	Cause    error
}

// Error implements error.
func (e *SequenceError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("sequence %d, expected %d: %v", e.Seq, e.Expected, e.Cause)
}

// Unwrap exposes the sequence classification sentinel.
func (e *SequenceError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// JournalError identifies the sequence whose commit boundary failed.
type JournalError struct {
	Seq   uint64
	Cause error
}

// LostUpdateError identifies a stale candidate that was published over an
// already-published state of the same or later version.
type LostUpdateError struct {
	Seq              uint64
	SnapshotVersion  uint64
	HeadVersion      uint64
	CandidateVersion uint64
}

// Error implements error.
func (e *LostUpdateError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("lost update at sequence %d: snapshot version %d, head version %d, candidate version %d", e.Seq, e.SnapshotVersion, e.HeadVersion, e.CandidateVersion)
}

// Error implements error.
func (e *JournalError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("journal commit at sequence %d: %v", e.Seq, e.Cause)
}

// Unwrap exposes both ErrJournal and the underlying store failure.
func (e *JournalError) Unwrap() []error {
	if e == nil {
		return nil
	}
	return []error{ErrJournal, e.Cause}
}

// Error implements error.
func (e *OperationalError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("terminate pod %s after %d attempts: %v", e.Pod, e.Attempts, e.Cause)
}

// Unwrap exposes the latest operational cause.
func (e *OperationalError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}
