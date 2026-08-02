package engine

import (
	"context"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/Elia-Youssef/berth-demo/internal/core"
	"github.com/Elia-Youssef/berth-demo/internal/journal"
)

// Naive deliberately models a stale read-evaluate-publish allocator. It is
// synchronized enough to be race-free, but the configured window publishes a
// stale state after another candidate with the same parent has already won.
type Naive struct {
	config   NaiveConfig
	appender *journal.Appender

	view atomic.Pointer[naiveView]

	mu          sync.Mutex
	expected    uint64
	exhausted   bool
	closing     bool
	active      uint64
	idle        chan struct{}
	fatal       error
	window      *naiveWindowState
	windowReady *naiveWindowReady
	closed      chan struct{}
	lost        *LostUpdateError
}

type naiveView struct {
	head      *core.State
	snapshots map[uint64]*core.State
	records   []Record
}

type naiveWindowState struct {
	spec     NaiveWindow
	base     *core.State
	arrived  uint8
	aborted  bool
	abortErr error
	release  chan struct{}
	turns    [2]chan struct{}
	abort    chan struct{}
	done     chan struct{}
}

// naiveWindowReady gives all early second-window callers one stable window
// identity. Closing its signal wakes every waiter; each then either joins that
// window or observes its terminal abort reason rather than waiting on a later
// retry window.
type naiveWindowReady struct {
	signal chan struct{}
	window *naiveWindowState
}

type naiveEvaluation struct {
	submission Submission
	snapshot   *core.State
	next       *core.State
	outcome    core.Outcome
	effect     core.Effect
	err        error
	window     *naiveWindowState
}

var _ Engine = (*Naive)(nil)

// NewNaive starts the fresh-journal negative-control engine.
func NewNaive(config NaiveConfig) (*Naive, error) {
	if err := validateNaiveConfig(config); err != nil {
		return nil, err
	}
	size, err := config.Journal.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, constructorJournalError(err)
	}
	if size != 0 {
		return nil, fmt.Errorf("%w: fresh journal is not empty", ErrInvalidConfig)
	}
	if _, err := config.Journal.Seek(0, io.SeekStart); err != nil {
		return nil, constructorJournalError(err)
	}
	appender, err := journal.NewAppender(config.Journal, config.Origin)
	if err != nil {
		return nil, constructorJournalError(err)
	}
	if err := config.Journal.Sync(); err != nil {
		return nil, constructorJournalError(err)
	}

	state := &core.State{}
	view := &naiveView{
		head:      state,
		snapshots: map[uint64]*core.State{0: state},
		records:   []Record{},
	}
	engine := &Naive{
		config:      config,
		appender:    appender,
		expected:    config.FirstSequence,
		idle:        make(chan struct{}),
		windowReady: newNaiveWindowReady(),
		closed:      make(chan struct{}),
	}
	engine.view.Store(view)
	return engine, nil
}

func validateNaiveConfig(config NaiveConfig) error {
	if isNil(config.Journal) || config.Window.First >= config.Window.Second ||
		config.Window.First < config.FirstSequence || config.Window.Second != config.Window.First+1 {
		return ErrInvalidConfig
	}
	return nil
}

// Submit processes exact next transport sequences. The two configured window
// sequences must arrive in distinct Submit calls so each caller represents one
// independently evaluated allocator request.
func (e *Naive) Submit(ctx context.Context, submissions []Submission) ([]Result, error) {
	if e == nil || isNil(ctx) {
		return nil, ErrInvalidSubmission
	}
	if len(submissions) == 0 {
		return []Result{}, nil
	}
	cloned := make([]Submission, len(submissions))
	for index, submission := range submissions {
		var ok bool
		cloned[index], ok = cloneSubmission(submission)
		if !ok {
			return nil, ErrInvalidSubmission
		}
	}
	if containsWindowPair(cloned, e.config.Window) {
		return nil, ErrInvalidSubmission
	}
	if err := e.beginSubmit(); err != nil {
		return nil, err
	}
	defer e.finishSubmit()

	results := make([]Result, len(cloned))
	for index, submission := range cloned {
		result, err := e.submitOne(ctx, submission)
		if err != nil {
			return results, err
		}
		results[index] = result
	}
	return results, nil
}

func containsWindowPair(submissions []Submission, window NaiveWindow) bool {
	first, second := false, false
	for _, submission := range submissions {
		if submission.Seq == window.First {
			first = true
		}
		if submission.Seq == window.Second {
			second = true
		}
	}
	return first && second
}

func (e *Naive) beginSubmit() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closing {
		return ErrClosed
	}
	if e.fatal != nil {
		return e.fatal
	}
	e.active++
	return nil
}

func (e *Naive) finishSubmit() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.active--
	if e.closing && e.active == 0 {
		close(e.idle)
	}
}

func (e *Naive) submitOne(ctx context.Context, submission Submission) (Result, error) {
	evaluation, err := e.admit(ctx, submission)
	if err != nil {
		return Result{}, err
	}
	if evaluation.window == nil {
		return e.commit(evaluation)
	}
	return e.commitWindow(ctx, evaluation)
}

func (e *Naive) admit(ctx context.Context, submission Submission) (naiveEvaluation, error) {
	for {
		if err := ctx.Err(); err != nil {
			return naiveEvaluation{}, err
		}
		e.mu.Lock()
		if e.fatal != nil {
			err := e.fatal
			e.mu.Unlock()
			return naiveEvaluation{}, err
		}
		if e.closing {
			e.mu.Unlock()
			return naiveEvaluation{}, ErrClosed
		}
		if e.exhausted {
			err := &SequenceError{Seq: submission.Seq, Expected: e.expected, Cause: ErrSequenceExhausted}
			e.mu.Unlock()
			return naiveEvaluation{}, err
		}
		if submission.Seq != e.expected {
			if submission.Seq == e.config.Window.Second && e.expected == e.config.Window.First && e.window == nil {
				ready := e.windowReady
				closed := e.closed
				e.mu.Unlock()
				select {
				case <-ready.signal:
					return e.admitWindowSecond(ctx, submission, ready.window)
				case <-closed:
					return naiveEvaluation{}, ErrClosed
				case <-ctx.Done():
					return naiveEvaluation{}, ctx.Err()
				}
			}
			cause := ErrSequenceBehind
			if submission.Seq > e.expected {
				cause = ErrReorderWindow
			}
			err := &SequenceError{Seq: submission.Seq, Expected: e.expected, Cause: cause}
			e.mu.Unlock()
			return naiveEvaluation{}, err
		}

		if active := e.window; active != nil {
			if submission.Seq == active.spec.Second {
				e.advanceExpected()
				base := active.base
				e.mu.Unlock()
				return evaluateNaively(submission, base, active), nil
			}
			done := active.done
			e.mu.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return naiveEvaluation{}, ctx.Err()
			}
		}

		base := e.view.Load().head
		if submission.Seq == e.config.Window.First {
			window := newNaiveWindow(e.config.Window, base)
			e.window = window
			e.windowReady.window = window
			close(e.windowReady.signal)
			e.advanceExpected()
			e.mu.Unlock()
			return evaluateNaively(submission, base, window), nil
		}
		e.advanceExpected()
		e.mu.Unlock()
		return evaluateNaively(submission, base, nil), nil
	}
}

func (e *Naive) admitWindowSecond(ctx context.Context, submission Submission, window *naiveWindowState) (naiveEvaluation, error) {
	if err := ctx.Err(); err != nil {
		return naiveEvaluation{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fatal != nil {
		return naiveEvaluation{}, e.fatal
	}
	if window == nil || window.aborted {
		return naiveEvaluation{}, windowAbortErrorLocked(window)
	}
	if e.closing {
		return naiveEvaluation{}, ErrClosed
	}
	if e.window != window || e.expected != window.spec.Second {
		cause := ErrSequenceBehind
		if submission.Seq > e.expected {
			cause = ErrReorderWindow
		}
		return naiveEvaluation{}, &SequenceError{Seq: submission.Seq, Expected: e.expected, Cause: cause}
	}
	e.advanceExpected()
	return evaluateNaively(submission, window.base, window), nil
}

func (e *Naive) advanceExpected() {
	if e.expected == ^uint64(0) {
		e.exhausted = true
		return
	}
	e.expected++
}

func newNaiveWindow(spec NaiveWindow, base *core.State) *naiveWindowState {
	window := &naiveWindowState{
		spec:    spec,
		base:    base,
		release: make(chan struct{}),
		abort:   make(chan struct{}),
		done:    make(chan struct{}),
	}
	window.turns[0] = make(chan struct{})
	window.turns[1] = make(chan struct{})
	close(window.turns[0])
	return window
}

func newNaiveWindowReady() *naiveWindowReady {
	return &naiveWindowReady{signal: make(chan struct{})}
}

func evaluateNaively(submission Submission, snapshot *core.State, window *naiveWindowState) naiveEvaluation {
	next, outcome, effect, err := snapshot.Apply(submission.Cmd)
	return naiveEvaluation{
		submission: submission,
		snapshot:   snapshot,
		next:       next,
		outcome:    outcome,
		effect:     effect,
		err:        err,
		window:     window,
	}
}

func (e *Naive) commitWindow(ctx context.Context, evaluation naiveEvaluation) (Result, error) {
	window := evaluation.window
	e.mu.Lock()
	if window.aborted {
		err := windowAbortErrorLocked(window)
		e.mu.Unlock()
		return Result{}, err
	}
	window.arrived++
	if window.arrived == 2 {
		close(window.release)
	}
	e.mu.Unlock()

	select {
	case <-window.release:
	case <-window.abort:
		e.mu.Lock()
		err := windowAbortErrorLocked(window)
		e.mu.Unlock()
		return Result{}, err
	case <-ctx.Done():
		e.mu.Lock()
		if window.aborted {
			err := windowAbortErrorLocked(window)
			e.mu.Unlock()
			return Result{}, err
		}
		if window.arrived < 2 {
			e.abortWindowLocked(window, ctx.Err())
			e.mu.Unlock()
			return Result{}, ctx.Err()
		}
		e.mu.Unlock()
		select {
		case <-window.release:
		case <-window.abort:
			e.mu.Lock()
			err := windowAbortErrorLocked(window)
			e.mu.Unlock()
			return Result{}, err
		}
	}

	turn := 0
	if evaluation.submission.Seq == window.spec.Second {
		turn = 1
	}
	select {
	case <-window.turns[turn]:
	case <-window.abort:
		e.mu.Lock()
		err := windowAbortErrorLocked(window)
		e.mu.Unlock()
		return Result{}, err
	}
	result, err := e.commit(evaluation)

	e.mu.Lock()
	if turn == 0 {
		if !window.aborted {
			close(window.turns[1])
		}
	} else if e.window == window && !window.aborted {
		e.window = nil
		close(window.done)
	}
	e.mu.Unlock()
	return result, err
}

func (e *Naive) abortWindowLocked(window *naiveWindowState, cause error) {
	if window == nil || window.aborted {
		return
	}
	window.aborted = true
	window.abortErr = cause
	close(window.abort)
	close(window.done)
	if e.window == window {
		e.window = nil
		e.expected = window.spec.First
		e.exhausted = false
		e.windowReady = newNaiveWindowReady()
	}
}

func windowAbortErrorLocked(window *naiveWindowState) error {
	if window != nil && window.abortErr != nil {
		return window.abortErr
	}
	return ErrClosed
}

func (e *Naive) commit(evaluation naiveEvaluation) (Result, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fatal != nil {
		return Result{}, e.fatal
	}

	if evaluation.err != nil {
		result := Result{Effect: cloneEffect(evaluation.effect), Err: cloneError(evaluation.err)}
		e.publishRecordLocked(Record{
			Submission: evaluation.submission,
			Result:     cloneResult(result),
			Version:    e.view.Load().head.Version(),
		}, nil)
		return result, nil
	}

	if err := e.appender.Append(journal.Frame{Seq: evaluation.submission.Seq, Command: evaluation.submission.Cmd, Outcome: evaluation.outcome}); err != nil {
		return Result{}, e.failLocked(&JournalError{Seq: evaluation.submission.Seq, Cause: err})
	}
	if err := e.config.Journal.Sync(); err != nil {
		return Result{}, e.failLocked(&JournalError{Seq: evaluation.submission.Seq, Cause: err})
	}

	head := e.view.Load().head
	if evaluation.next.Version() <= head.Version() && e.lost == nil {
		e.lost = &LostUpdateError{
			Seq:              evaluation.submission.Seq,
			SnapshotVersion:  evaluation.snapshot.Version(),
			HeadVersion:      head.Version(),
			CandidateVersion: evaluation.next.Version(),
		}
	}
	outcome := evaluation.outcome
	result := Result{Outcome: &outcome, Effect: cloneEffect(evaluation.effect)}
	e.publishRecordLocked(Record{
		Submission: evaluation.submission,
		Result:     cloneResult(result),
		Version:    evaluation.next.Version(),
	}, evaluation.next)
	return result, nil
}

func (e *Naive) failLocked(err error) error {
	if e.fatal == nil {
		e.fatal = err
	}
	return e.fatal
}

func (e *Naive) publishRecordLocked(record Record, accepted *core.State) {
	view := e.view.Load()
	records := make([]Record, len(view.records)+1)
	copy(records, view.records)
	records[len(view.records)] = cloneRecord(record)
	snapshots := make(map[uint64]*core.State, len(view.snapshots)+1)
	for version, state := range view.snapshots {
		snapshots[version] = state
	}
	head := view.head
	if accepted != nil {
		head = accepted
		snapshots[accepted.Version()] = accepted
	}
	e.view.Store(&naiveView{head: head, snapshots: snapshots, records: slices.Clip(records)})
}

// Snapshot returns the latest immutable published head.
func (e *Naive) Snapshot() *core.State {
	if e == nil {
		return nil
	}
	view := e.view.Load()
	if view == nil {
		return nil
	}
	return view.head
}

// SnapshotAt returns the final publication retained for one state version.
func (e *Naive) SnapshotAt(version uint64) (*core.State, bool) {
	if e == nil {
		return nil, false
	}
	view := e.view.Load()
	if view == nil {
		return nil, false
	}
	state, found := view.snapshots[version]
	return state, found
}

// Records returns cloned processed records in inclusive transport-sequence order.
func (e *Naive) Records(fromSeq, toSeq uint64) []Record {
	if e == nil || fromSeq > toSeq {
		return []Record{}
	}
	view := e.view.Load()
	if view == nil {
		return []Record{}
	}
	first, _ := slices.BinarySearchFunc(view.records, fromSeq, func(record Record, sequence uint64) int {
		if record.Submission.Seq < sequence {
			return -1
		}
		if record.Submission.Seq > sequence {
			return 1
		}
		return 0
	})
	records := make([]Record, 0)
	for index := first; index < len(view.records) && view.records[index].Submission.Seq <= toSeq; index++ {
		records = append(records, cloneRecord(view.records[index]))
	}
	return records
}

// OperationalErrors reports no entries because the negative-control engine has no effects worker.
func (*Naive) OperationalErrors() []OperationalError {
	return []OperationalError{}
}

// LostUpdate returns a copy of the first detected stale publish.
func (e *Naive) LostUpdate() *LostUpdateError {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.lost == nil {
		return nil
	}
	copy := *e.lost
	return &copy
}

// Shutdown closes admission, releases a blocked incomplete window, and waits
// for all previously admitted submissions to return.
func (e *Naive) Shutdown(ctx context.Context) error {
	if e == nil || isNil(ctx) {
		return ErrInvalidSubmission
	}
	e.mu.Lock()
	if !e.closing {
		e.closing = true
		close(e.closed)
		if e.window != nil && e.window.arrived < 2 {
			e.abortWindowLocked(e.window, ErrClosed)
		}
		if e.active == 0 {
			close(e.idle)
		}
	}
	idle := e.idle
	e.mu.Unlock()
	select {
	case <-idle:
		e.mu.Lock()
		fatal := e.fatal
		e.mu.Unlock()
		return fatal
	case <-ctx.Done():
		return ctx.Err()
	}
}
