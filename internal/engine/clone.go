package engine

import (
	"slices"

	"github.com/Elia-Youssef/berth-demo/internal/core"
)

func cloneSubmission(submission Submission) (Submission, bool) {
	command, ok := cloneCommand(submission.Cmd)
	if !ok {
		return Submission{}, false
	}
	submission.Cmd = command
	return submission, true
}

func cloneCommand(command core.Command) (core.Command, bool) {
	switch value := command.(type) {
	case core.Allocate:
		value.Players = slices.Clip(slices.Clone(value.Players))
		value.PlayerNames = slices.Clip(slices.Clone(value.PlayerNames))
		return value, true
	case core.Confirm:
		return value, true
	case core.Release:
		return value, true
	case core.Disconnect:
		return value, true
	case core.Reconnect:
		return value, true
	case core.Heartbeat:
		return value, true
	case core.Cordon:
		return value, true
	case core.Uncordon:
		return value, true
	case core.Drain:
		return value, true
	case core.PodAdd:
		return value, true
	case core.PodCrash:
		return value, true
	case core.Tick:
		return value, true
	default:
		return nil, false
	}
}

func commandsEqual(left, right core.Command) bool {
	switch leftValue := left.(type) {
	case core.Allocate:
		rightValue, ok := right.(core.Allocate)
		return ok && leftValue.Key == rightValue.Key &&
			leftValue.Session == rightValue.Session &&
			leftValue.SessionName == rightValue.SessionName &&
			leftValue.Fleet == rightValue.Fleet &&
			leftValue.Seats == rightValue.Seats &&
			slices.Equal(leftValue.Players, rightValue.Players) &&
			slices.Equal(leftValue.PlayerNames, rightValue.PlayerNames) &&
			leftValue.Deadline == rightValue.Deadline
	case core.Confirm:
		rightValue, ok := right.(core.Confirm)
		return ok && leftValue == rightValue
	case core.Release:
		rightValue, ok := right.(core.Release)
		return ok && leftValue == rightValue
	case core.Disconnect:
		rightValue, ok := right.(core.Disconnect)
		return ok && leftValue == rightValue
	case core.Reconnect:
		rightValue, ok := right.(core.Reconnect)
		return ok && leftValue == rightValue
	case core.Heartbeat:
		rightValue, ok := right.(core.Heartbeat)
		return ok && leftValue == rightValue
	case core.Cordon:
		rightValue, ok := right.(core.Cordon)
		return ok && leftValue == rightValue
	case core.Uncordon:
		rightValue, ok := right.(core.Uncordon)
		return ok && leftValue == rightValue
	case core.Drain:
		rightValue, ok := right.(core.Drain)
		return ok && leftValue == rightValue
	case core.PodAdd:
		rightValue, ok := right.(core.PodAdd)
		return ok && leftValue == rightValue
	case core.PodCrash:
		rightValue, ok := right.(core.PodCrash)
		return ok && leftValue == rightValue
	case core.Tick:
		rightValue, ok := right.(core.Tick)
		return ok && leftValue == rightValue
	default:
		return false
	}
}

func cloneRecord(record Record) Record {
	record.Submission, _ = cloneSubmission(record.Submission)
	record.Result = cloneResult(record.Result)
	return record
}

func cloneResult(result Result) Result {
	if result.Outcome != nil {
		outcome := *result.Outcome
		result.Outcome = &outcome
	}
	result.Effect = cloneEffect(result.Effect)
	if rejection, ok := result.Err.(*core.RejectionError); ok && rejection != nil {
		cloned := *rejection
		result.Err = &cloned
	}
	return result
}

func cloneEffect(effect core.Effect) core.Effect {
	effect.Placed = slices.Clip(slices.Clone(effect.Placed))
	for index := range effect.Placed {
		effect.Placed[index].Players = slices.Clip(slices.Clone(effect.Placed[index].Players))
	}
	effect.Reclaimed = slices.Clip(slices.Clone(effect.Reclaimed))
	effect.Candidates = slices.Clip(slices.Clone(effect.Candidates))
	for index := range effect.Candidates {
		if effect.Candidates[index].Rejected != nil {
			rejection := *effect.Candidates[index].Rejected
			effect.Candidates[index].Rejected = &rejection
		}
	}
	effect.Displaced = slices.Clip(slices.Clone(effect.Displaced))
	effect.DrainOverdue = slices.Clip(slices.Clone(effect.DrainOverdue))
	effect.Terminate = slices.Clip(slices.Clone(effect.Terminate))
	return effect
}
