package engine_test

import (
	"context"
	"errors"
	"math/rand"
	"os"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Elia-Youssef/berth-demo/internal/core"
	"github.com/Elia-Youssef/berth-demo/internal/engine"
	"github.com/Elia-Youssef/berth-demo/internal/verify"
)

func TestContention(t *testing.T) {
	plan := contentionPlan()
	want := serialFingerprint(t, plan)
	shards := shuffledShards(plan, 4)
	previous := runtime.GOMAXPROCS(1)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	for _, processors := range []int{1, 2, 4, 8, 16} {
		runtime.GOMAXPROCS(processors)
		got := runFencedContention(t, shards, uint64(len(plan)+1))
		if got != want {
			t.Fatalf("GOMAXPROCS=%d fingerprint = 0x%016x, want 0x%016x", processors, got, want)
		}
	}
}

func TestContentionNaive(t *testing.T) {
	plan := contentionPlan()
	journal, err := os.CreateTemp(t.TempDir(), "naive-contention-*.journal")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := journal.Close(); err != nil {
			t.Errorf("close journal: %v", err)
		}
	})
	naive, err := engine.NewNaive(engine.NaiveConfig{
		Journal: journal, FirstSequence: 0, Window: engine.NaiveWindow{First: 5, Second: 6},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := naive.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown naive: %v", err)
		}
	})
	for _, submission := range plan[:5] {
		results, err := naive.Submit(context.Background(), []engine.Submission{submission})
		if err != nil || len(results) != 1 || results[0].Err != nil {
			t.Fatalf("naive prefix sequence %d = (%+v, %v)", submission.Seq, results, err)
		}
	}

	start := make(chan struct{})
	windowResults := make(chan error, 2)
	for _, submission := range plan[5:7] {
		submission := submission
		go func() {
			<-start
			results, err := naive.Submit(context.Background(), []engine.Submission{submission})
			if err == nil && (len(results) != 1 || results[0].Err != nil || results[0].Outcome == nil) {
				err = context.DeadlineExceeded
			}
			windowResults <- err
		}()
	}
	close(start)
	for range 2 {
		if err := <-windowResults; err != nil {
			t.Fatal(err)
		}
	}
	retry, err := naive.Submit(context.Background(), []engine.Submission{plan[7]})
	if err != nil || len(retry) != 1 || retry[0].Err != nil || !retry[0].Effect.Replayed {
		t.Fatalf("naive retry = (%+v, %v)", retry, err)
	}
	lost := naive.LostUpdate()
	if lost == nil || lost.Seq != 6 {
		t.Fatalf("naive lost update = %#v", lost)
	}
	verifyErr := verify.VerifyNaiveHistory(naive.Records(0, 7), naive.Snapshot(), 6)
	var issue *verify.DoubleIssueError
	if !errors.As(verifyErr, &issue) {
		t.Fatalf("verify naive history = %v, want DoubleIssueError", verifyErr)
	}
	if issue.Capacity != 12 || issue.Issued != 14 || !slices.Equal(issue.Sessions, []core.SessionID{0, 1}) {
		t.Fatalf("double issue = %#v", issue)
	}
}

type noOpTerminator struct{}

func (noOpTerminator) Terminate(context.Context, core.Evictable) error { return nil }

func runFencedContention(t *testing.T, shards [][]engine.Submission, reorderWindow uint64) uint64 {
	t.Helper()
	journal, err := os.CreateTemp(t.TempDir(), "contention-*.journal")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := journal.Close(); err != nil {
			t.Errorf("close journal: %v", err)
		}
	})
	fenced, err := engine.NewFenced(engine.Config{
		Journal: journal, FirstSequence: 0, Terminator: noOpTerminator{}, QueueCapacity: len(shards), ReorderWindow: reorderWindow,
		BatchSize: len(shards), BatchWait: 0, TerminationRetry: time.Millisecond, TerminationTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	type submissionResult struct {
		err      error
		rejected []uint64
	}
	completed := make(chan submissionResult, len(shards))
	var workers sync.WaitGroup
	for _, shard := range shards {
		shard := slices.Clone(shard)
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			results, submitErr := fenced.Submit(context.Background(), shard)
			if submitErr == nil && len(results) != len(shard) {
				submitErr = context.DeadlineExceeded
			}
			rejected := make([]uint64, 0)
			if submitErr == nil {
				for index, result := range results {
					if result.Err == nil {
						continue
					}
					var rejection *core.RejectionError
					if !errors.As(result.Err, &rejection) {
						submitErr = result.Err
						break
					}
					rejected = append(rejected, shard[index].Seq)
				}
			}
			completed <- submissionResult{err: submitErr, rejected: rejected}
		}()
	}
	close(start)
	workers.Wait()
	close(completed)
	rejected := make([]uint64, 0, 2)
	for result := range completed {
		if result.err != nil {
			t.Fatal(result.err)
		}
		rejected = append(rejected, result.rejected...)
	}
	slices.Sort(rejected)
	if !slices.Equal(rejected, []uint64{6, 7}) {
		t.Fatalf("fenced rejected sequences = %v, want [6 7]", rejected)
	}
	fingerprint := fenced.Snapshot().Fingerprint()
	if err := fenced.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	return fingerprint
}

func serialFingerprint(t *testing.T, plan []engine.Submission) uint64 {
	t.Helper()
	state := &core.State{}
	for _, submission := range plan {
		next, _, _, err := state.Apply(submission.Cmd)
		if err != nil {
			var rejected *core.RejectionError
			if !errors.As(err, &rejected) {
				t.Fatalf("serial sequence %d: %v", submission.Seq, err)
			}
			continue
		}
		state = next
	}
	return state.Fingerprint()
}

func shuffledShards(plan []engine.Submission, frontends int) [][]engine.Submission {
	indices := make([]int, len(plan))
	for index := range indices {
		indices[index] = index
	}
	random := rand.New(rand.NewSource(81))
	random.Shuffle(len(indices), func(left, right int) { indices[left], indices[right] = indices[right], indices[left] })
	shards := make([][]engine.Submission, frontends)
	for index, planIndex := range indices {
		shard := index % frontends
		shards[shard] = append(shards[shard], plan[planIndex])
	}
	return shards
}

func contentionPlan() []engine.Submission {
	return []engine.Submission{
		{Seq: 0, Cmd: core.PodAdd{Pod: 0, PodName: "pod-0", Fleet: 0, FleetName: "fleet", Capacity: 12, Node: 0}},
		{Seq: 1, Cmd: externalAllocate(1, 0, "alpha", 0)},
		{Seq: 2, Cmd: core.Release{Session: 0}},
		{Seq: 3, Cmd: externalAllocate(2, 1, "bravo", 7)},
		{Seq: 4, Cmd: core.Release{Session: 1}},
		{Seq: 5, Cmd: externalAllocate(3, 0, "alpha", 0)},
		{Seq: 6, Cmd: externalAllocate(4, 1, "bravo", 7)},
		{Seq: 7, Cmd: externalAllocate(4, 1, "bravo", 7)},
	}
}

func externalAllocate(keyByte byte, session uint32, name string, firstPlayer uint32) core.Allocate {
	players := make([]core.PlayerID, 7)
	names := make([]string, 7)
	for index := range players {
		players[index] = core.PlayerID(firstPlayer + uint32(index))
		names[index] = name + "-" + string(rune('1'+index))
	}
	key := core.IdempotencyKey{keyByte}
	return core.Allocate{Key: key, Session: core.SessionID(session), SessionName: name, Fleet: 0, Seats: 7, Players: players, PlayerNames: names, Deadline: 100}
}
