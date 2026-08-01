package engine

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/Elia-Youssef/berth-demo/internal/core"
)

type effectUpdate struct {
	entry OperationalError
}

type terminationTask struct {
	capability core.Evictable
	sequence   uint64
	attempts   uint64
	lastCause  error
	retryAt    time.Time
	completed  bool
}

func (e *Fenced) runEffects(ctx context.Context) {
	defer close(e.effectDone)
	tasks := make(map[core.PodID]*terminationTask)
	select {
	case <-ctx.Done():
		return
	case <-e.effectWake:
	}
	for {
		if ctx.Err() != nil {
			return
		}
		e.refreshTerminationTasks(tasks, false)
		pod, task, wait, found := nextTerminationTask(tasks)
		if !found {
			select {
			case <-ctx.Done():
				return
			case <-e.effectWake:
				e.refreshTerminationTasks(tasks, true)
			}
			continue
		}
		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				stopTimer(timer)
				return
			case <-e.effectWake:
				stopTimer(timer)
				e.refreshTerminationTasks(tasks, true)
				continue
			case <-timer.C:
			}
		}
		if ctx.Err() != nil {
			return
		}

		attemptContext, cancel := context.WithTimeout(ctx, e.config.TerminationTimeout)
		err := e.config.Terminator.Terminate(attemptContext, task.capability)
		cancel()
		if lifecycleErr := ctx.Err(); lifecycleErr != nil && errors.Is(err, lifecycleErr) {
			return
		}
		task.attempts++
		if err == nil {
			task.completed = true
			if task.lastCause != nil {
				e.sendEffectUpdate(OperationalError{
					Seq:      task.sequence,
					Pod:      pod,
					Attempts: task.attempts,
					Pending:  false,
					Cause:    task.lastCause,
				})
			}
			continue
		}

		task.lastCause = err
		task.retryAt = time.Now().Add(e.config.TerminationRetry)
		e.sendEffectUpdate(OperationalError{
			Seq:      task.sequence,
			Pod:      pod,
			Attempts: task.attempts,
			Pending:  true,
			Cause:    err,
		})
	}
}

func (e *Fenced) sendEffectUpdate(entry OperationalError) {
	e.effectUpdate <- effectUpdate{entry: entry}
}

func (e *Fenced) refreshTerminationTasks(tasks map[core.PodID]*terminationTask, retryNow bool) {
	view := e.view.Load()
	if view == nil || view.head == nil {
		return
	}
	origin := greatestEligibleOrigins(view.eligible)
	for _, pod := range view.head.Pods() {
		capability, err := core.NewEvictable(pod)
		if err != nil {
			continue
		}
		sequence, eligible := origin[pod.ID]
		if !eligible {
			continue
		}
		task, found := tasks[pod.ID]
		if !found {
			tasks[pod.ID] = &terminationTask{
				capability: capability,
				sequence:   sequence,
			}
			continue
		}
		if task.completed {
			continue
		}
		task.capability = capability
		if sequence > task.sequence {
			task.sequence = sequence
		}
		if retryNow && task.lastCause != nil {
			task.retryAt = time.Time{}
		}
	}
}

func greatestEligibleOrigins(effects []eligibleEffect) map[core.PodID]uint64 {
	origin := make(map[core.PodID]uint64)
	for _, effect := range effects {
		for _, capability := range effect.terminate {
			if capability == nil {
				continue
			}
			pod := capability.PodID()
			if existing, found := origin[pod]; !found || effect.sequence > existing {
				origin[pod] = effect.sequence
			}
		}
	}
	return origin
}

func nextTerminationTask(tasks map[core.PodID]*terminationTask) (core.PodID, *terminationTask, time.Duration, bool) {
	pods := make([]core.PodID, 0, len(tasks))
	for pod, task := range tasks {
		if !task.completed {
			pods = append(pods, pod)
		}
	}
	if len(pods) == 0 {
		return 0, nil, 0, false
	}
	slices.Sort(pods)
	now := time.Now()
	var (
		waitingPod  core.PodID
		waitingTask *terminationTask
		waiting     time.Duration
	)
	for _, pod := range pods {
		task := tasks[pod]
		if task.retryAt.IsZero() || !task.retryAt.After(now) {
			return pod, task, 0, true
		}
		delay := task.retryAt.Sub(now)
		if waitingTask == nil || delay < waiting || delay == waiting && pod < waitingPod {
			waitingPod, waitingTask, waiting = pod, task, delay
		}
	}
	return waitingPod, waitingTask, waiting, true
}

func (o *owner) applyEffectUpdate(update effectUpdate) {
	entry := update.entry
	operational := slices.Clone(o.view.operational)
	index, found := slices.BinarySearchFunc(operational, entry.Pod, func(existing OperationalError, pod core.PodID) int {
		if existing.Pod < pod {
			return -1
		}
		if existing.Pod > pod {
			return 1
		}
		return 0
	})
	if found {
		operational[index] = entry
	} else {
		operational = slices.Insert(operational, index, entry)
	}
	o.view = &publishedView{
		head:        o.view.head,
		snapshots:   o.view.snapshots,
		records:     o.view.records,
		eligible:    o.view.eligible,
		operational: slices.Clip(operational),
	}
	o.engine.view.Store(o.view)
}
