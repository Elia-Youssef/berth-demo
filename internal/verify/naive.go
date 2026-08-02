package verify

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/Elia-Youssef/berth-demo/internal/api"
	"github.com/Elia-Youssef/berth-demo/internal/core"
	"github.com/Elia-Youssef/berth-demo/internal/engine"
	"github.com/Elia-Youssef/berth-demo/internal/journal"
)

const (
	naiveFirstWindowSequence  uint64 = 5
	naiveSecondWindowSequence uint64 = 6
)

// DoubleIssueError reports accepted allocation history whose live seat claims exceed pod capacity.
type DoubleIssueError struct {
	Seq      uint64
	Pod      core.PodID
	Capacity uint16
	Issued   uint32
	Sessions []core.SessionID
}

// NaiveEvidence is the fully verified, read-only result of the deterministic
// naive negative control. Engine admission is closed before this value is
// returned, while its retained head, records, and snapshots remain available
// for evidence presentation.
type NaiveEvidence struct {
	Engine  *engine.Naive
	Issue   *DoubleIssueError
	Version uint64
}

// Error implements error.
func (e *DoubleIssueError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("double issue at sequence %d: pod %s capacity %d, issued %d, sessions %v", e.Seq, e.Pod, e.Capacity, e.Issued, e.Sessions)
}

// PrepareNaiveControl derives, runs, and fully verifies the deterministic negative control from canonical inventory.
// It returns an already-shut-down engine so evidence consumers cannot submit new commands.
func PrepareNaiveControl(ctx context.Context, scenario []byte, store engine.JournalStore) (evidence *NaiveEvidence, runErr error) {
	if ctx == nil || store == nil {
		return nil, errors.New("naive control requires context and journal store")
	}
	inputs, err := api.DecodeJSONLInputs(bytes.NewReader(scenario))
	if err != nil {
		return nil, fmt.Errorf("decode naive control inventory: %w", err)
	}
	podInput, err := firstPodInput(inputs)
	if err != nil {
		return nil, err
	}
	plan, capacity, err := buildNaiveControlPlan(podInput)
	if err != nil {
		return nil, err
	}

	naive, err := engine.NewNaive(engine.NaiveConfig{
		Journal: store, Origin: 0, FirstSequence: 0,
		Window: engine.NaiveWindow{First: naiveFirstWindowSequence, Second: naiveSecondWindowSequence},
	})
	if err != nil {
		return nil, fmt.Errorf("start naive control: %w", err)
	}
	stopped := false
	defer func() {
		if !stopped {
			if shutdownErr := naive.Shutdown(context.Background()); shutdownErr != nil {
				runErr = errors.Join(runErr, fmt.Errorf("shut down naive control: %w", shutdownErr))
			}
		}
	}()

	for _, submission := range plan[:naiveFirstWindowSequence] {
		if err := submitNaiveControl(ctx, naive, submission); err != nil {
			return nil, err
		}
	}
	if err := submitNaiveWindow(ctx, naive, plan[naiveFirstWindowSequence], plan[naiveSecondWindowSequence]); err != nil {
		return nil, err
	}
	if err := submitNaiveControl(ctx, naive, plan[7]); err != nil {
		return nil, err
	}

	lost := naive.LostUpdate()
	if lost == nil || lost.Seq != naiveSecondWindowSequence || lost.SnapshotVersion >= lost.HeadVersion || lost.CandidateVersion != lost.HeadVersion {
		return nil, fmt.Errorf("naive control did not record the pinned lost update: %#v", lost)
	}
	head := naive.Snapshot()
	records := naive.Records(0, 7)
	issueErr := VerifyNaiveHistory(records, head, lost.Seq)
	var issue *DoubleIssueError
	if !errors.As(issueErr, &issue) {
		return nil, issueErr
	}
	if issue.Pod != 0 || issue.Capacity != capacity {
		return nil, fmt.Errorf("naive issue does not match derived inventory: %#v", issue)
	}
	if err := naive.Shutdown(context.Background()); err != nil {
		return nil, fmt.Errorf("shut down naive control: %w", err)
	}
	stopped = true
	diverged, err := journalReplayDiverges(store, head)
	if err != nil {
		return nil, err
	}
	if !diverged {
		return nil, errors.New("naive journal replay unexpectedly reproduces the published head")
	}
	return &NaiveEvidence{Engine: naive, Issue: issue, Version: lost.HeadVersion}, nil
}

// RunNaiveControl derives and executes the deterministic negative control from canonical inventory.
// A successful control returns a typed DoubleIssueError; nil means the unsafe engine failed to fail.
func RunNaiveControl(ctx context.Context, scenario []byte, store engine.JournalStore) error {
	evidence, err := PrepareNaiveControl(ctx, scenario, store)
	if err != nil {
		return err
	}
	return evidence.Issue
}

func firstPodInput(inputs []api.JSONLInput) (api.CommandInput, error) {
	for _, input := range inputs {
		if input.Input.Kind == "pod-add" {
			if input.Input.Pod == "" || input.Input.Fleet == "" || input.Input.Capacity < 2 {
				return api.CommandInput{}, fmt.Errorf("naive control requires a named pod with capacity at least two")
			}
			return input.Input, nil
		}
	}
	return api.CommandInput{}, errors.New("naive control scenario has no pod inventory")
}

func buildNaiveControlPlan(input api.CommandInput) ([]engine.Submission, uint16, error) {
	seats := input.Capacity/2 + 1
	if seats == 0 || uint32(seats)*2 <= uint32(input.Capacity) {
		return nil, 0, errors.New("naive control capacity cannot produce an over-claim")
	}
	players0, names0 := controlRoster(0, seats)
	players1, names1 := controlRoster(uint32(seats), seats)
	alloc0Setup := core.Allocate{Key: controlKey(1), Session: 0, SessionName: "control-session-0", Fleet: 0, Seats: seats, Players: players0, PlayerNames: names0, Deadline: 100}
	alloc1Setup := core.Allocate{Key: controlKey(2), Session: 1, SessionName: "control-session-1", Fleet: 0, Seats: seats, Players: players1, PlayerNames: names1, Deadline: 100}
	alloc0Window := alloc0Setup
	alloc0Window.Key = controlKey(3)
	alloc1Window := alloc1Setup
	alloc1Window.Key = controlKey(4)
	plan := []engine.Submission{
		{Seq: 0, Cmd: core.PodAdd{Pod: 0, PodName: input.Pod, Fleet: 0, FleetName: input.Fleet, Capacity: input.Capacity, Node: input.Node}},
		{Seq: 1, Cmd: alloc0Setup},
		{Seq: 2, Cmd: core.Release{Session: 0}},
		{Seq: 3, Cmd: alloc1Setup},
		{Seq: 4, Cmd: core.Release{Session: 1}},
		{Seq: naiveFirstWindowSequence, Cmd: alloc0Window},
		{Seq: naiveSecondWindowSequence, Cmd: alloc1Window},
		{Seq: 7, Cmd: alloc1Window},
	}
	return plan, input.Capacity, nil
}

func controlRoster(first uint32, seats uint16) ([]core.PlayerID, []string) {
	players := make([]core.PlayerID, seats)
	names := make([]string, seats)
	for index := range players {
		id := first + uint32(index)
		players[index] = core.PlayerID(id)
		names[index] = fmt.Sprintf("control-player-%02d", id)
	}
	return players, names
}

func controlKey(value byte) core.IdempotencyKey {
	var key core.IdempotencyKey
	key[len(key)-1] = value
	return key
}

func submitNaiveControl(ctx context.Context, naive *engine.Naive, submission engine.Submission) error {
	results, err := naive.Submit(ctx, []engine.Submission{submission})
	if err != nil {
		return fmt.Errorf("submit naive control sequence %d: %w", submission.Seq, err)
	}
	if len(results) != 1 || results[0].Err != nil || results[0].Outcome == nil {
		return fmt.Errorf("naive control sequence %d was not accepted", submission.Seq)
	}
	return nil
}

func submitNaiveWindow(ctx context.Context, naive *engine.Naive, first, second engine.Submission) error {
	type reply struct {
		sequence uint64
		err      error
	}
	replies := make(chan reply, 2)
	for _, submission := range []engine.Submission{first, second} {
		submission := submission
		go func() {
			replies <- reply{sequence: submission.Seq, err: submitNaiveControl(ctx, naive, submission)}
		}()
	}
	for range 2 {
		result := <-replies
		if result.err != nil {
			return fmt.Errorf("naive window sequence %d: %w", result.sequence, result.err)
		}
	}
	return nil
}

type liveClaim struct {
	pod   core.PodID
	seats uint16
}

// VerifyNaiveHistory returns the first typed over-issue found in accepted naive history.
func VerifyNaiveHistory(records []engine.Record, head *core.State, sequence uint64) error {
	if head == nil {
		return errors.New("naive history requires a published head")
	}
	for _, pod := range head.Pods() {
		issue, err := detectDoubleIssue(records, head, sequence, pod.ID, pod.Capacity)
		if err == nil {
			return issue
		}
	}
	return errors.New("naive history contains no cross-history double issue")
}

func detectDoubleIssue(records []engine.Record, head *core.State, sequence uint64, pod core.PodID, capacity uint16) (*DoubleIssueError, error) {
	active := make(map[core.SessionID]liveClaim)
	for _, record := range records {
		if record.Result.Outcome == nil || record.Result.Err != nil {
			continue
		}
		switch command := record.Submission.Cmd.(type) {
		case core.Allocate:
			if !record.Result.Effect.Replayed {
				active[command.Session] = liveClaim{pod: record.Result.Outcome.Pod, seats: record.Result.Outcome.Seats}
			}
		case core.Release:
			delete(active, command.Session)
		}
	}
	sessions := make([]core.SessionID, 0, len(active))
	var issued uint32
	for session, claim := range active {
		if claim.pod != pod {
			continue
		}
		sessions = append(sessions, session)
		issued += uint32(claim.seats)
	}
	slices.Sort(sessions)
	if issued <= uint32(capacity) || len(sessions) < 2 {
		return nil, fmt.Errorf("naive history did not exceed pod capacity: issued %d capacity %d sessions %v", issued, capacity, sessions)
	}
	var accounted uint32
	for _, session := range head.Sessions() {
		if session.Placed && session.Pod == pod {
			accounted += uint32(session.ClaimedSeats)
		}
	}
	if accounted >= issued {
		return nil, fmt.Errorf("naive published head accounts for all issued seats: %d", accounted)
	}
	return &DoubleIssueError{Seq: sequence, Pod: pod, Capacity: capacity, Issued: issued, Sessions: sessions}, nil
}

func journalReplayDiverges(store engine.JournalStore, head *core.State) (bool, error) {
	if _, err := store.Seek(0, io.SeekStart); err != nil {
		return false, fmt.Errorf("seek naive journal: %w", err)
	}
	read, err := journal.ReadAll(store)
	if err != nil {
		return false, fmt.Errorf("read naive journal: %w", err)
	}
	state := &core.State{}
	mismatch := false
	for _, frame := range read.Frames {
		next, outcome, _, applyErr := state.Apply(frame.Command)
		if applyErr != nil {
			mismatch = true
			continue
		}
		if outcome != frame.Outcome {
			mismatch = true
		}
		state = next
	}
	return mismatch && state.Fingerprint() != head.Fingerprint(), nil
}
