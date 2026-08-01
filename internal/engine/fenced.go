package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"sync/atomic"

	"github.com/Elia-Youssef/berth-demo/internal/core"
	"github.com/Elia-Youssef/berth-demo/internal/journal"
)

// Fenced serializes command commits and atomically publishes immutable views.
type Fenced struct {
	config Config

	view atomic.Pointer[publishedView]

	requests        chan *request
	admissionFence  chan struct{}
	admissionClosed chan struct{}
	fenceWake       chan struct{}
	shutdownWake    chan struct{}
	ownerDone       chan struct{}
	effectWake      chan struct{}
	effectUpdate    chan effectUpdate
	effectDone      chan struct{}
	effectCancel    context.CancelFunc

	stopping atomic.Bool
	closing  atomic.Bool
	fatal    atomic.Pointer[terminalError]
	terminal atomic.Pointer[terminalError]
}

type publishedView struct {
	head        *core.State
	snapshots   []*core.State
	records     []Record
	eligible    []eligibleEffect
	operational []OperationalError
}

type eligibleEffect struct {
	sequence  uint64
	terminate []core.Evictable
}

type terminalError struct {
	err error
}

type request struct {
	ctx         context.Context
	submissions []Submission
	results     []Result
	remaining   int
	admitted    atomic.Bool
	reply       chan response
}

type response struct {
	results []Result
	err     error
}

var _ Engine = (*Fenced)(nil)

// NewFenced starts an engine over an empty journal store.
func NewFenced(config Config) (*Fenced, error) {
	if err := validateConfig(config); err != nil {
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
	view := &publishedView{
		head:      state,
		snapshots: []*core.State{state},
	}
	return startFenced(config, appender, view, nil), nil
}

// RecoverFenced verifies and resumes an existing journal before starting admission.
func RecoverFenced(config Config) (*Fenced, journal.ReadResult, error) {
	var result journal.ReadResult
	if err := validateConfig(config); err != nil {
		return nil, result, err
	}
	if _, err := config.Journal.Seek(0, io.SeekStart); err != nil {
		return nil, result, constructorJournalError(err)
	}
	recovered, result, err := journal.Recover(config.Journal)
	if err != nil {
		return nil, result, err
	}
	if len(result.Frames) != 0 {
		last := result.Frames[len(result.Frames)-1].Seq
		if last == ^uint64(0) {
			return nil, result, &SequenceError{Seq: config.FirstSequence, Expected: last, Cause: ErrSequenceExhausted}
		}
		if config.FirstSequence <= last {
			return nil, result, &SequenceError{Seq: config.FirstSequence, Expected: last + 1, Cause: ErrSequenceBehind}
		}
	}
	if result.Truncated {
		if err := config.Journal.Truncate(result.ValidBytes); err != nil {
			return nil, result, constructorJournalError(err)
		}
	}
	if _, err := config.Journal.Seek(result.ValidBytes, io.SeekStart); err != nil {
		return nil, result, constructorJournalError(err)
	}
	appender, err := journal.ResumeAppender(config.Journal, result)
	if err != nil {
		return nil, result, constructorJournalError(err)
	}
	if err := config.Journal.Sync(); err != nil {
		return nil, result, constructorJournalError(err)
	}

	view, seen, err := recoveredView(result)
	if err != nil {
		return nil, result, err
	}
	if view.head.Version() != recovered.Version() {
		return nil, result, fmt.Errorf("rebuild recovered state: %w", journal.ErrCorrupt)
	}
	engine := startFenced(config, appender, view, seen)
	engine.wakeEffects()
	return engine, result, nil
}

func startFenced(config Config, appender *journal.Appender, view *publishedView, seen map[uint64]core.Command) *Fenced {
	if seen == nil {
		seen = make(map[uint64]core.Command)
	}
	effectContext, cancelEffects := context.WithCancel(context.Background())
	engine := &Fenced{
		config:          config,
		requests:        make(chan *request, config.QueueCapacity),
		admissionFence:  make(chan struct{}, 1),
		admissionClosed: make(chan struct{}),
		fenceWake:       make(chan struct{}, 1),
		shutdownWake:    make(chan struct{}, 1),
		ownerDone:       make(chan struct{}),
		effectWake:      make(chan struct{}, 1),
		effectUpdate:    make(chan effectUpdate),
		effectDone:      make(chan struct{}),
		effectCancel:    cancelEffects,
	}
	engine.admissionFence <- struct{}{}
	engine.view.Store(view)
	go engine.runEffects(effectContext)
	go engine.runOwner(appender, view, seen)
	return engine
}

func validateConfig(config Config) error {
	if isNil(config.Journal) || isNil(config.Terminator) || config.QueueCapacity <= 0 ||
		config.ReorderWindow == 0 || config.BatchSize <= 0 || config.BatchWait < 0 ||
		config.TerminationRetry <= 0 || config.TerminationTimeout <= 0 {
		return ErrInvalidConfig
	}
	return nil
}

func isNil(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return reflected.IsNil()
	default:
		return false
	}
}

func constructorJournalError(cause error) error {
	return errors.Join(ErrJournal, cause)
}

func recoveredView(result journal.ReadResult) (*publishedView, map[uint64]core.Command, error) {
	state := &core.State{}
	snapshots := []*core.State{state}
	records := make([]Record, 0, len(result.Frames))
	eligible := make([]eligibleEffect, 0)
	seen := make(map[uint64]core.Command, len(result.Frames))
	for _, frame := range result.Frames {
		next, recomputed, effect, err := state.Apply(frame.Command)
		if err != nil || recomputed != frame.Outcome {
			return nil, nil, &journal.DivergenceError{
				Seq:        frame.Seq,
				Recorded:   frame.Outcome,
				Recomputed: recomputed,
				Cause:      err,
			}
		}
		command, ok := cloneCommand(frame.Command)
		if !ok {
			return nil, nil, fmt.Errorf("rebuild sequence %d: %w", frame.Seq, journal.ErrCorrupt)
		}
		outcome := frame.Outcome
		records = append(records, Record{
			Submission: Submission{Seq: frame.Seq, Cmd: command},
			Result: Result{
				Outcome: &outcome,
				Effect:  cloneEffect(effect),
			},
			Version: next.Version(),
		})
		if len(effect.Terminate) != 0 {
			eligible = append(eligible, eligibleEffect{
				sequence:  frame.Seq,
				terminate: slices.Clip(slices.Clone(effect.Terminate)),
			})
		}
		seen[frame.Seq] = command
		state = next
		snapshots = append(snapshots, state)
	}
	return &publishedView{
		head:      state,
		snapshots: slices.Clip(snapshots),
		records:   slices.Clip(records),
		eligible:  slices.Clip(eligible),
	}, seen, nil
}

// Submit atomically admits a request envelope for ordered processing.
func (e *Fenced) Submit(ctx context.Context, submissions []Submission) ([]Result, error) {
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
	if fatal := e.fatal.Load(); fatal != nil {
		return nil, fatal.err
	}

	req := &request{
		ctx:         ctx,
		submissions: cloned,
		results:     make([]Result, len(cloned)),
		remaining:   len(cloned),
		reply:       make(chan response, 1),
	}
	if err := e.sendForAdmission(ctx, req); err != nil {
		return nil, err
	}

	select {
	case reply := <-req.reply:
		return reply.results, reply.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (e *Fenced) sendForAdmission(ctx context.Context, req *request) error {
	if e.stopping.Load() {
		return e.waitForAdmissionClose(ctx)
	}
	select {
	case <-e.admissionClosed:
		return e.closedError()
	case <-ctx.Done():
		return ctx.Err()
	case <-e.admissionFence:
	}
	if e.stopping.Load() {
		e.releaseAdmissionFence()
		return e.waitForAdmissionClose(ctx)
	}
	select {
	case e.requests <- req:
		e.releaseAdmissionFence()
		return nil
	case <-ctx.Done():
		e.releaseAdmissionFence()
		return ctx.Err()
	}
}

func (e *Fenced) releaseAdmissionFence() {
	e.admissionFence <- struct{}{}
	if e.stopping.Load() {
		select {
		case e.fenceWake <- struct{}{}:
		default:
		}
	}
}

func (e *Fenced) waitForAdmissionClose(ctx context.Context) error {
	select {
	case <-e.admissionClosed:
		return e.closedError()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Fenced) closedError() error {
	if fatal := e.fatal.Load(); fatal != nil {
		return fatal.err
	}
	return ErrClosed
}

// Snapshot returns the current immutable state pointer.
func (e *Fenced) Snapshot() *core.State {
	if e == nil {
		return nil
	}
	view := e.view.Load()
	if view == nil {
		return nil
	}
	return view.head
}

// SnapshotAt returns a retained immutable state version.
func (e *Fenced) SnapshotAt(version uint64) (*core.State, bool) {
	if e == nil {
		return nil, false
	}
	view := e.view.Load()
	if view == nil || version >= uint64(len(view.snapshots)) {
		return nil, false
	}
	return view.snapshots[version], true
}

// Records returns cloned processed records in the inclusive sequence range.
func (e *Fenced) Records(fromSeq, toSeq uint64) []Record {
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

// OperationalErrors returns the latest immutable termination-failure view.
func (e *Fenced) OperationalErrors() []OperationalError {
	if e == nil {
		return []OperationalError{}
	}
	view := e.view.Load()
	if view == nil {
		return []OperationalError{}
	}
	return slices.Clone(view.operational)
}

// Shutdown closes admission and waits for both engine workers.
func (e *Fenced) Shutdown(ctx context.Context) error {
	if e == nil || isNil(ctx) {
		return ErrInvalidSubmission
	}
	if e.stopping.CompareAndSwap(false, true) {
		select {
		case e.shutdownWake <- struct{}{}:
		default:
		}
	}
	select {
	case <-e.ownerDone:
		terminal := e.terminal.Load()
		if terminal == nil {
			return nil
		}
		return terminal.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Fenced) wakeEffects() {
	select {
	case e.effectWake <- struct{}{}:
	default:
	}
}
