package engine

import (
	"errors"
	"slices"
	"time"

	"github.com/Elia-Youssef/berth-demo/internal/core"
	"github.com/Elia-Youssef/berth-demo/internal/journal"
)

type pendingSubmission struct {
	request    *request
	index      int
	submission Submission
}

type owner struct {
	engine    *Fenced
	appender  *journal.Appender
	view      *publishedView
	state     *core.State
	expected  uint64
	exhausted bool
	seen      map[uint64]core.Command
	pending   map[uint64]pendingSubmission
	active    map[*request]struct{}
	fatal     error
}

func (e *Fenced) runOwner(appender *journal.Appender, view *publishedView, seen map[uint64]core.Command) {
	owner := &owner{
		engine:   e,
		appender: appender,
		view:     view,
		state:    view.head,
		expected: e.config.FirstSequence,
		seen:     seen,
		pending:  make(map[uint64]pendingSubmission),
		active:   make(map[*request]struct{}),
	}
	owner.run()
}

func (o *owner) run() {
	for {
		if o.engine.stopping.Load() {
			select {
			case <-o.engine.admissionFence:
				o.engine.closing.Store(true)
				close(o.engine.admissionClosed)
				o.finishShutdown()
				return
			default:
			}
		}

		select {
		case req := <-o.engine.requests:
			batch := o.collectBatch(req)
			for _, item := range batch {
				o.admit(item)
			}
			o.processContiguous()
		case update := <-o.engine.effectUpdate:
			o.applyEffectUpdate(update)
		case <-o.engine.shutdownWake:
		case <-o.engine.fenceWake:
		}
	}
}

func (o *owner) collectBatch(first *request) []*request {
	batch := make([]*request, 0, o.engine.config.BatchSize)
	batch = append(batch, first)
	if len(batch) == o.engine.config.BatchSize {
		return batch
	}
	if o.engine.config.BatchWait == 0 {
		for len(batch) < o.engine.config.BatchSize {
			select {
			case req := <-o.engine.requests:
				batch = append(batch, req)
			default:
				return batch
			}
		}
		return batch
	}

	timer := time.NewTimer(o.engine.config.BatchWait)
	defer stopTimer(timer)
	for len(batch) < o.engine.config.BatchSize {
		select {
		case req := <-o.engine.requests:
			batch = append(batch, req)
		case update := <-o.engine.effectUpdate:
			o.applyEffectUpdate(update)
		case <-o.engine.shutdownWake:
			return batch
		case <-o.engine.fenceWake:
			if o.engine.stopping.Load() {
				return batch
			}
		case <-timer.C:
			return batch
		}
	}
	return batch
}

func stopTimer(timer *time.Timer) {
	if timer == nil || !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

func (o *owner) admit(req *request) {
	if o.fatal != nil {
		req.reply <- response{err: o.fatal}
		return
	}
	if err := req.ctx.Err(); err != nil {
		req.reply <- response{err: err}
		return
	}
	if transportError := o.validateRequest(req.submissions); transportError != nil {
		req.reply <- response{err: transportError}
		return
	}
	for index, submission := range req.submissions {
		o.seen[submission.Seq] = submission.Cmd
		o.pending[submission.Seq] = pendingSubmission{
			request:    req,
			index:      index,
			submission: submission,
		}
	}
	o.active[req] = struct{}{}
	req.admitted.Store(true)
}

func (o *owner) validateRequest(submissions []Submission) error {
	var (
		conflictSeq  uint64
		hasConflict  bool
		duplicateSeq uint64
		hasDuplicate bool
	)
	batch := make(map[uint64]core.Command, len(submissions))
	for _, submission := range submissions {
		if existing, found := o.seen[submission.Seq]; found {
			if commandsEqual(existing, submission.Cmd) {
				if !hasDuplicate || submission.Seq < duplicateSeq {
					duplicateSeq, hasDuplicate = submission.Seq, true
				}
			} else if !hasConflict || submission.Seq < conflictSeq {
				conflictSeq, hasConflict = submission.Seq, true
			}
		}
		if existing, found := batch[submission.Seq]; found {
			if commandsEqual(existing, submission.Cmd) {
				if !hasDuplicate || submission.Seq < duplicateSeq {
					duplicateSeq, hasDuplicate = submission.Seq, true
				}
			} else if !hasConflict || submission.Seq < conflictSeq {
				conflictSeq, hasConflict = submission.Seq, true
			}
		} else {
			batch[submission.Seq] = submission.Cmd
		}
	}
	if hasConflict {
		return &SequenceError{Seq: conflictSeq, Expected: o.expected, Cause: ErrSequenceConflict}
	}
	if hasDuplicate {
		return &SequenceError{Seq: duplicateSeq, Expected: o.expected, Cause: ErrSequenceDuplicate}
	}
	if o.exhausted {
		return &SequenceError{Seq: submissions[0].Seq, Expected: o.expected, Cause: ErrSequenceExhausted}
	}
	for _, submission := range submissions {
		if submission.Seq < o.expected {
			return &SequenceError{Seq: submission.Seq, Expected: o.expected, Cause: ErrSequenceBehind}
		}
		if submission.Seq-o.expected >= o.engine.config.ReorderWindow {
			return &SequenceError{Seq: submission.Seq, Expected: o.expected, Cause: ErrReorderWindow}
		}
	}
	return nil
}

func (o *owner) processContiguous() {
	for o.fatal == nil && !o.exhausted {
		pending, found := o.pending[o.expected]
		if !found {
			return
		}
		delete(o.pending, o.expected)
		sequence := o.expected
		if err := o.processOne(pending); err != nil {
			o.poison(err)
			return
		}
		if sequence == ^uint64(0) {
			o.exhausted = true
			return
		}
		o.expected++
	}
}

func (o *owner) processOne(pending pendingSubmission) error {
	next, outcome, effect, applyErr := o.state.Apply(pending.submission.Cmd)
	if applyErr != nil {
		result := Result{Effect: cloneEffect(effect), Err: cloneError(applyErr)}
		pending.request.results[pending.index] = result
		record := Record{
			Submission: pending.submission,
			Result:     cloneResult(result),
			Version:    o.state.Version(),
		}
		o.publishRecord(record, nil)
		o.completeOne(pending.request)
		return nil
	}

	frame := journal.Frame{Seq: pending.submission.Seq, Command: pending.submission.Cmd, Outcome: outcome}
	if err := o.appender.Append(frame); err != nil {
		return &JournalError{Seq: pending.submission.Seq, Cause: err}
	}
	if err := o.engine.config.Journal.Sync(); err != nil {
		return &JournalError{Seq: pending.submission.Seq, Cause: err}
	}

	resultOutcome := outcome
	result := Result{Outcome: &resultOutcome, Effect: cloneEffect(effect)}
	pending.request.results[pending.index] = result
	record := Record{
		Submission: pending.submission,
		Result:     cloneResult(result),
		Version:    next.Version(),
	}
	o.state = next
	o.publishRecord(record, next)
	o.completeOne(pending.request)
	return nil
}

func cloneError(err error) error {
	if rejection, ok := err.(*core.RejectionError); ok && rejection != nil {
		copy := *rejection
		return &copy
	}
	return err
}

func (o *owner) publishRecord(record Record, accepted *core.State) {
	records := make([]Record, len(o.view.records)+1)
	copy(records, o.view.records)
	records[len(o.view.records)] = cloneRecord(record)
	snapshots := o.view.snapshots
	if accepted != nil {
		snapshots = make([]*core.State, len(o.view.snapshots)+1)
		copy(snapshots, o.view.snapshots)
		snapshots[len(o.view.snapshots)] = accepted
	}
	o.view = &publishedView{
		head:        o.state,
		snapshots:   snapshots,
		records:     records,
		eligible:    o.view.eligible,
		operational: o.view.operational,
	}
	o.engine.view.Store(o.view)
}

func (o *owner) completeOne(req *request) {
	req.remaining--
	if req.remaining != 0 {
		return
	}
	delete(o.active, req)
	req.reply <- response{results: req.results}
	o.publishEligible(req)
	o.engine.wakeEffects()
}

func (o *owner) publishEligible(req *request) {
	added := 0
	for _, result := range req.results {
		if result.Outcome != nil && len(result.Effect.Terminate) != 0 {
			added++
		}
	}
	if added == 0 {
		return
	}
	eligible := make([]eligibleEffect, len(o.view.eligible), len(o.view.eligible)+added)
	copy(eligible, o.view.eligible)
	for index, result := range req.results {
		if result.Outcome == nil || len(result.Effect.Terminate) == 0 {
			continue
		}
		eligible = append(eligible, eligibleEffect{
			sequence:  req.submissions[index].Seq,
			terminate: slices.Clip(slices.Clone(result.Effect.Terminate)),
		})
	}
	o.view = &publishedView{
		head:        o.view.head,
		snapshots:   o.view.snapshots,
		records:     o.view.records,
		eligible:    slices.Clip(eligible),
		operational: o.view.operational,
	}
	o.engine.view.Store(o.view)
}

func (o *owner) poison(err error) {
	if !errors.Is(err, ErrJournal) {
		return
	}
	o.fatal = err
	o.engine.fatal.Store(&terminalError{err: err})
	if o.engine.stopping.CompareAndSwap(false, true) {
		select {
		case o.engine.shutdownWake <- struct{}{}:
		default:
		}
	}
}

func (o *owner) finishShutdown() {
	for {
		select {
		case req := <-o.engine.requests:
			o.admit(req)
		default:
			goto drained
		}
	}

drained:
	if o.fatal == nil {
		o.processContiguous()
	}
	terminal := o.fatal
	if terminal == nil && len(o.pending) != 0 {
		minimum := ^uint64(0)
		for sequence := range o.pending {
			if sequence < minimum {
				minimum = sequence
			}
		}
		terminal = &SequenceError{Seq: minimum, Expected: o.expected, Cause: ErrSequenceGap}
	}
	if terminal != nil {
		o.failActive(terminal)
	}

	o.engine.effectCancel()
	for {
		select {
		case update := <-o.engine.effectUpdate:
			o.applyEffectUpdate(update)
		case <-o.engine.effectDone:
			o.markOperationalStopped()
			o.engine.terminal.Store(&terminalError{err: terminal})
			close(o.engine.ownerDone)
			return
		}
	}
}

func (o *owner) failActive(err error) {
	for req := range o.active {
		req.reply <- response{results: req.results, err: err}
		delete(o.active, req)
	}
}

func (o *owner) markOperationalStopped() {
	if len(o.view.operational) == 0 {
		return
	}
	operational := slices.Clone(o.view.operational)
	changed := false
	for index := range operational {
		if operational[index].Pending {
			operational[index].Pending = false
			changed = true
		}
	}
	if changed {
		o.view = &publishedView{
			head:        o.view.head,
			snapshots:   o.view.snapshots,
			records:     o.view.records,
			eligible:    o.view.eligible,
			operational: operational,
		}
		o.engine.view.Store(o.view)
	}
}
