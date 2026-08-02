package engine

import (
	"context"
	"io"
	"time"

	"github.com/Elia-Youssef/berth-demo/internal/core"
)

// Metadata carries process-local scenario annotations that never enter core state or journal data.
type Metadata struct {
	Beat string
	Note string
}

// Submission binds an ingress sequence to one immutable core command and optional metadata.
type Submission struct {
	Seq  uint64
	Cmd  core.Command
	Meta Metadata
}

// Result is the aligned domain result for one submission.
type Result struct {
	Outcome *core.Outcome
	Effect  core.Effect
	Err     error
}

// Record is one process-visible submission and its published state version.
type Record struct {
	Submission Submission
	Result     Result
	Version    uint64
}

// Engine is the ordered command and immutable snapshot boundary.
type Engine interface {
	Submit(ctx context.Context, submissions []Submission) ([]Result, error)
	Snapshot() *core.State
	SnapshotAt(version uint64) (*core.State, bool)
	Records(fromSeq, toSeq uint64) []Record
	OperationalErrors() []OperationalError
	Shutdown(ctx context.Context) error
}

// JournalStore is exclusively owned by a running engine but opened and closed
// by its caller.
type JournalStore interface {
	io.Reader
	io.Writer
	io.Seeker
	Truncate(size int64) error
	Sync() error
}

// Terminator performs the sole post-commit external effect.
type Terminator interface {
	Terminate(ctx context.Context, capability core.Evictable) error
}

// Config fixes queueing, recovery, batching, and effect retry behavior.
type Config struct {
	Journal            JournalStore
	Origin             core.Instant
	FirstSequence      uint64
	Terminator         Terminator
	QueueCapacity      int
	ReorderWindow      uint64
	BatchSize          int
	BatchWait          time.Duration
	TerminationRetry   time.Duration
	TerminationTimeout time.Duration
}

// NaiveWindow identifies the two adjacent transport sequences that deliberately
// evaluate from one immutable head before either result is published.
type NaiveWindow struct {
	First  uint64
	Second uint64
}

// NaiveConfig configures the deliberately unsafe fresh-journal engine used by
// the proof-layer negative control.
type NaiveConfig struct {
	Journal       JournalStore
	Origin        core.Instant
	FirstSequence uint64
	Window        NaiveWindow
}

// OperationalError is the latest observed termination failure for one pod.
type OperationalError struct {
	Seq      uint64
	Pod      core.PodID
	Attempts uint64
	Pending  bool
	Cause    error
}
