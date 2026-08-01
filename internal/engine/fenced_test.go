package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Elia-Youssef/berth-demo/internal/core"
)

type terminatorFunc func(context.Context, core.Evictable) error

func (function terminatorFunc) Terminate(ctx context.Context, capability core.Evictable) error {
	return function(ctx, capability)
}

type observedDoneContext struct {
	context.Context
	once     sync.Once
	observed chan struct{}
}

func (ctx *observedDoneContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.observed) })
	return ctx.Context.Done()
}

func openTestJournal(t *testing.T) *os.File {
	t.Helper()
	path := filepath.Join(t.TempDir(), "engine.journal")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := file.Close(); err != nil {
			t.Errorf("close journal: %v", err)
		}
	})
	return file
}

func testConfig(journal JournalStore, terminator Terminator) Config {
	return Config{
		Journal:            journal,
		FirstSequence:      0,
		Terminator:         terminator,
		QueueCapacity:      8,
		ReorderWindow:      16,
		BatchSize:          4,
		BatchWait:          0,
		TerminationRetry:   time.Second,
		TerminationTimeout: time.Second,
	}
}

func successfulTerminator() Terminator {
	return terminatorFunc(func(context.Context, core.Evictable) error { return nil })
}

func shutdownEngine(t *testing.T, engine *Fenced) {
	t.Helper()
	if err := engine.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

func podAdd(pod core.PodID, capacity uint16) core.PodAdd {
	return core.PodAdd{
		Pod:       pod,
		PodName:   "pod-" + pod.String(),
		Fleet:     0,
		FleetName: "fleet-0",
		Capacity:  capacity,
	}
}

func TestFencedReordersAndAlignsResults(t *testing.T) {
	engine, err := NewFenced(testConfig(openTestJournal(t), successfulTerminator()))
	if err != nil {
		t.Fatal(err)
	}

	results, err := engine.Submit(context.Background(), []Submission{
		{Seq: 1, Cmd: core.Cordon{Pod: 0}, Meta: Metadata{Beat: "cordon"}},
		{Seq: 0, Cmd: podAdd(0, 4), Meta: Metadata{Beat: "add"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || results[0].Outcome == nil || results[1].Outcome == nil {
		t.Fatalf("unexpected aligned results: %+v", results)
	}
	if results[0].Outcome.Version != 2 || results[1].Outcome.Version != 1 {
		t.Fatalf("results were not aligned to caller order: %+v", results)
	}
	records := engine.Records(0, 1)
	if len(records) != 2 || records[0].Submission.Seq != 0 || records[1].Submission.Seq != 1 {
		t.Fatalf("records not in process order: %+v", records)
	}
	if got := engine.Snapshot().Version(); got != 2 {
		t.Fatalf("head version = %d, want 2", got)
	}
	shutdownEngine(t, engine)
}

func TestRejectionAdvancesWithoutJournalAppend(t *testing.T) {
	file := openTestJournal(t)
	engine, err := NewFenced(testConfig(file, successfulTerminator()))
	if err != nil {
		t.Fatal(err)
	}
	header, err := file.Seek(0, 2)
	if err != nil {
		t.Fatal(err)
	}
	results, err := engine.Submit(context.Background(), []Submission{{Seq: 0, Cmd: core.Cordon{Pod: 99}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].Err == nil || results[0].Outcome != nil {
		t.Fatalf("unexpected rejection result: %+v", results)
	}
	after, err := file.Seek(0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if after != header {
		t.Fatalf("rejection changed journal size: %d -> %d", header, after)
	}
	if engine.Snapshot().Version() != 0 {
		t.Fatal("rejection changed state version")
	}
	records := engine.Records(0, 0)
	if len(records) != 1 || records[0].Version != 0 {
		t.Fatalf("unexpected rejection record: %+v", records)
	}
	shutdownEngine(t, engine)
}

func TestDuplicateConflictAndWindowAreAtomic(t *testing.T) {
	config := testConfig(openTestJournal(t), successfulTerminator())
	config.ReorderWindow = 2
	engine, err := NewFenced(config)
	if err != nil {
		t.Fatal(err)
	}
	command := podAdd(0, 4)
	if _, err := engine.Submit(context.Background(), []Submission{{Seq: 0, Cmd: command}}); err != nil {
		t.Fatal(err)
	}
	if results, err := engine.Submit(context.Background(), []Submission{{Seq: 0, Cmd: command}}); results != nil || !errors.Is(err, ErrSequenceDuplicate) {
		t.Fatalf("duplicate = (%+v, %v)", results, err)
	}
	conflict := command
	conflict.Capacity++
	if results, err := engine.Submit(context.Background(), []Submission{{Seq: 0, Cmd: conflict}}); results != nil || !errors.Is(err, ErrSequenceConflict) {
		t.Fatalf("conflict = (%+v, %v)", results, err)
	}
	if results, err := engine.Submit(context.Background(), []Submission{
		{Seq: 2, Cmd: core.Tick{Now: 2}},
		{Seq: 2, Cmd: core.Tick{Now: 2}},
		{Seq: 2, Cmd: core.Tick{Now: 3}},
	}); results != nil || !errors.Is(err, ErrSequenceConflict) {
		t.Fatalf("conflict precedence = (%+v, %v)", results, err)
	}
	if results, err := engine.Submit(context.Background(), []Submission{
		{Seq: 1, Cmd: core.Tick{Now: 1}},
		{Seq: 3, Cmd: core.Tick{Now: 3}},
	}); results != nil || !errors.Is(err, ErrReorderWindow) {
		t.Fatalf("window = (%+v, %v)", results, err)
	}
	if _, err := engine.Submit(context.Background(), []Submission{{Seq: 1, Cmd: core.Tick{Now: 1}}}); err != nil {
		t.Fatalf("atomic validation inserted part of rejected request: %v", err)
	}
	shutdownEngine(t, engine)
}

func TestMaxSequenceStillClassifiesSeenDuplicateAndConflict(t *testing.T) {
	config := testConfig(openTestJournal(t), successfulTerminator())
	config.FirstSequence = ^uint64(0)
	engine, err := NewFenced(config)
	if err != nil {
		t.Fatal(err)
	}
	command := core.Tick{Now: 1}
	if _, err := engine.Submit(context.Background(), []Submission{{Seq: ^uint64(0), Cmd: command}}); err != nil {
		t.Fatal(err)
	}
	if results, err := engine.Submit(context.Background(), []Submission{{Seq: ^uint64(0), Cmd: command}}); results != nil || !errors.Is(err, ErrSequenceDuplicate) {
		t.Fatalf("max duplicate = (%+v, %v)", results, err)
	}
	if results, err := engine.Submit(context.Background(), []Submission{{Seq: ^uint64(0), Cmd: core.Tick{Now: 2}}}); results != nil || !errors.Is(err, ErrSequenceConflict) {
		t.Fatalf("max conflict = (%+v, %v)", results, err)
	}
	shutdownEngine(t, engine)
}

func TestRecoverFencedContinuesVerifiedJournal(t *testing.T) {
	file := openTestJournal(t)
	config := testConfig(file, successfulTerminator())
	engine, err := NewFenced(config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Submit(context.Background(), []Submission{{Seq: 0, Cmd: podAdd(0, 4)}}); err != nil {
		t.Fatal(err)
	}
	fingerprint := engine.Snapshot().Fingerprint()
	shutdownEngine(t, engine)

	config.FirstSequence = 1
	recovered, readResult, err := RecoverFenced(config)
	if err != nil {
		t.Fatal(err)
	}
	if len(readResult.Frames) != 1 || recovered.Snapshot().Fingerprint() != fingerprint {
		t.Fatalf("recovery mismatch: frames=%d fingerprint=%#x", len(readResult.Frames), recovered.Snapshot().Fingerprint())
	}
	if _, ok := recovered.SnapshotAt(1); !ok {
		t.Fatal("recovered accepted version not retained")
	}
	if _, err := recovered.Submit(context.Background(), []Submission{{Seq: 1, Cmd: core.Cordon{Pod: 0}}}); err != nil {
		t.Fatal(err)
	}
	shutdownEngine(t, recovered)
}

type failingSyncStore struct {
	*os.File
	mu       sync.Mutex
	syncCall int
	failAt   int
	failure  error
}

type blockingSyncStore struct {
	*os.File
	mu       sync.Mutex
	syncCall int
	blockAt  int
	entered  chan struct{}
	release  chan struct{}
}

func (store *blockingSyncStore) Sync() error {
	store.mu.Lock()
	store.syncCall++
	call := store.syncCall
	store.mu.Unlock()
	if call == store.blockAt {
		close(store.entered)
		<-store.release
	}
	return store.File.Sync()
}

func (store *failingSyncStore) Sync() error {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.syncCall++
	if store.syncCall == store.failAt {
		return store.failure
	}
	return store.File.Sync()
}

func TestJournalFailureIsStickyAndUnpublished(t *testing.T) {
	failure := errors.New("sync unavailable")
	store := &failingSyncStore{File: openTestJournal(t), failAt: 2, failure: failure}
	engine, err := NewFenced(testConfig(store, successfulTerminator()))
	if err != nil {
		t.Fatal(err)
	}
	results, err := engine.Submit(context.Background(), []Submission{{Seq: 0, Cmd: podAdd(0, 4)}})
	if len(results) != 1 || results[0].Outcome != nil || results[0].Err != nil ||
		len(results[0].Effect.Placed) != 0 || len(results[0].Effect.Terminate) != 0 {
		t.Fatalf("terminal result alignment = %+v", results)
	}
	var journalError *JournalError
	if !errors.Is(err, ErrJournal) || !errors.Is(err, failure) || !errors.As(err, &journalError) || journalError.Seq != 0 {
		t.Fatalf("unexpected journal error: %v", err)
	}
	if engine.Snapshot().Version() != 0 || len(engine.Records(0, 0)) != 0 {
		t.Fatal("failed commit became visible")
	}
	if later, laterErr := engine.Submit(context.Background(), []Submission{{Seq: 1, Cmd: core.Tick{Now: 1}}}); later != nil || laterErr != err {
		t.Fatalf("sticky failure = (%+v, %v), want same %v", later, laterErr, err)
	}
	if shutdownErr := engine.Shutdown(context.Background()); shutdownErr != err {
		t.Fatalf("shutdown error = %v, want %v", shutdownErr, err)
	}
}

func TestShutdownClosesOnlyAfterActiveSendCompletes(t *testing.T) {
	store := &blockingSyncStore{
		File:    openTestJournal(t),
		blockAt: 2,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	config := testConfig(store, successfulTerminator())
	config.QueueCapacity = 1
	engine, err := NewFenced(config)
	if err != nil {
		t.Fatal(err)
	}
	type callResult struct {
		results []Result
		err     error
	}
	results := make(chan callResult, 3)
	start := func(submission Submission) {
		go func() {
			got, submitErr := engine.Submit(context.Background(), []Submission{submission})
			results <- callResult{results: got, err: submitErr}
		}()
	}
	start(Submission{Seq: 0, Cmd: podAdd(0, 4)})
	<-store.entered
	start(Submission{Seq: 1, Cmd: core.Tick{Now: 1}})
	for len(engine.requests) != 1 {
		runtime.Gosched()
	}
	start(Submission{Seq: 2, Cmd: core.Tick{Now: 2}})
	for len(engine.admissionFence) != 0 {
		runtime.Gosched()
	}
	shutdownResult := make(chan error, 1)
	go func() { shutdownResult <- engine.Shutdown(context.Background()) }()
	for !engine.stopping.Load() {
		runtime.Gosched()
	}
	if engine.closing.Load() {
		t.Fatal("admission closed while an active channel send was still blocked")
	}
	postIntent := make(chan callResult, 1)
	postContext := &observedDoneContext{Context: context.Background(), observed: make(chan struct{})}
	go func() {
		got, submitErr := engine.Submit(postContext, []Submission{{Seq: 3, Cmd: core.Tick{Now: 3}}})
		postIntent <- callResult{results: got, err: submitErr}
	}()
	<-postContext.observed
	select {
	case result := <-postIntent:
		t.Fatalf("post-intent submission returned before actual close: (%+v, %v)", result.results, result.err)
	default:
	}
	close(store.release)
	for range 3 {
		result := <-results
		if result.err != nil || len(result.results) != 1 || result.results[0].Outcome == nil {
			t.Fatalf("eligible pre-close submission = (%+v, %v)", result.results, result.err)
		}
	}
	if err := <-shutdownResult; err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if !engine.closing.Load() {
		t.Fatal("owner never published the closed transition")
	}
	post := <-postIntent
	if post.results != nil || !errors.Is(post.err, ErrClosed) {
		t.Fatalf("post-intent submission = (%+v, %v)", post.results, post.err)
	}
}

func TestExplicitTickDeadlineBoundaries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		engine, err := NewFenced(testConfig(openTestJournal(t), successfulTerminator()))
		if err != nil {
			t.Fatal(err)
		}
		submissions := []Submission{
			{Seq: 0, Cmd: podAdd(0, 4)},
			{Seq: 1, Cmd: core.Allocate{Key: core.IdempotencyKey{1}, Session: 0, SessionName: "session-0", Fleet: 0, Seats: 1, Players: []core.PlayerID{0}, PlayerNames: []string{"player-0"}, Deadline: 10}},
			{Seq: 2, Cmd: core.Tick{Now: 9}},
		}
		if results, err := engine.Submit(context.Background(), submissions); err != nil || results[1].Err != nil {
			t.Fatalf("setup = (%+v, %v)", results, err)
		}
		if got := engine.Snapshot().Pods()[0].Occ.Count(core.Reserved); got != 1 {
			t.Fatalf("reserved at deadline-minus-one = %d", got)
		}
		results, err := engine.Submit(context.Background(), []Submission{{Seq: 3, Cmd: core.Tick{Now: 10}}})
		if err != nil || results[0].Err != nil || len(results[0].Effect.Reclaimed) != 1 {
			t.Fatalf("exact-deadline sweep = (%+v, %v)", results, err)
		}
		if got := engine.Snapshot().Pods()[0].Occ.Count(core.Reserved); got != 0 {
			t.Fatalf("reserved at exact deadline = %d", got)
		}

		if _, err := engine.Submit(context.Background(), []Submission{
			{Seq: 4, Cmd: core.Heartbeat{Pod: 0, Epoch: 1, Deadline: 20}},
			{Seq: 5, Cmd: core.Tick{Now: 19}},
		}); err != nil {
			t.Fatal(err)
		}
		if epoch := engine.Snapshot().Pods()[0].Epoch; epoch != 1 {
			t.Fatalf("epoch at heartbeat deadline-minus-one = %s", epoch)
		}
		if _, err := engine.Submit(context.Background(), []Submission{{Seq: 6, Cmd: core.Tick{Now: 20}}}); err != nil {
			t.Fatal(err)
		}
		if epoch := engine.Snapshot().Pods()[0].Epoch; epoch != 2 {
			t.Fatalf("epoch at heartbeat deadline = %s", epoch)
		}

		results, err = engine.Submit(context.Background(), []Submission{
			{Seq: 7, Cmd: core.Allocate{Key: core.IdempotencyKey{2}, Session: 1, SessionName: "session-1", Fleet: 0, Seats: 1, Players: []core.PlayerID{1}, PlayerNames: []string{"player-1"}, Deadline: 30}},
			{Seq: 8, Cmd: core.Confirm{Session: 1}},
			{Seq: 9, Cmd: core.Disconnect{Session: 1, Player: 1, Deadline: 30}},
			{Seq: 10, Cmd: core.Tick{Now: 29}},
			{Seq: 11, Cmd: core.Reconnect{Session: 1, Player: 1}},
			{Seq: 12, Cmd: core.Disconnect{Session: 1, Player: 1, Deadline: 40}},
			{Seq: 13, Cmd: core.Tick{Now: 40}},
			{Seq: 14, Cmd: core.Reconnect{Session: 1, Player: 1}},
		})
		if err != nil || results[4].Err != nil || results[7].Err == nil {
			t.Fatalf("reconnect boundaries = (%+v, %v)", results, err)
		}

		results, err = engine.Submit(context.Background(), []Submission{
			{Seq: 15, Cmd: core.Drain{Pod: 0, Deadline: 50}},
			{Seq: 16, Cmd: core.Tick{Now: 49}},
			{Seq: 17, Cmd: core.Tick{Now: 50}},
		})
		if err != nil || len(results[1].Effect.DrainOverdue) != 0 || len(results[2].Effect.DrainOverdue) != 1 {
			t.Fatalf("drain budget boundaries = (%+v, %v)", results, err)
		}
		shutdownEngine(t, engine)
	})
}

func TestBatchWaitUsesConfiguredCoalescingDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := testConfig(openTestJournal(t), successfulTerminator())
		config.BatchSize = 2
		config.BatchWait = 5 * time.Second
		engine, err := NewFenced(config)
		if err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		if _, err := engine.Submit(context.Background(), []Submission{{Seq: 0, Cmd: core.Tick{Now: 0}}}); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(started); elapsed != config.BatchWait {
			t.Fatalf("batch delay = %v, want %v", elapsed, config.BatchWait)
		}
		shutdownEngine(t, engine)
	})
}

func TestReorderStallAndCancellationAfterAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		engine, err := NewFenced(testConfig(openTestJournal(t), successfulTerminator()))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		req := &request{
			ctx:         ctx,
			submissions: []Submission{{Seq: 1, Cmd: core.Tick{Now: 1}}},
			results:     make([]Result, 1),
			remaining:   1,
			reply:       make(chan response, 1),
		}
		reply := make(chan error, 1)
		go func() {
			if sendErr := engine.sendForAdmission(ctx, req); sendErr != nil {
				reply <- sendErr
				return
			}
			select {
			case result := <-req.reply:
				reply <- result.err
			case <-ctx.Done():
				reply <- ctx.Err()
			}
		}()
		synctest.Wait()
		if !req.admitted.Load() {
			t.Fatal("future request was not admitted before cancellation")
		}
		if records := engine.Records(0, 1); len(records) != 0 {
			t.Fatalf("stalled future sequence was processed: %+v", records)
		}
		cancel()
		if err := <-reply; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled admitted request = %v", err)
		}
		if _, err := engine.Submit(context.Background(), []Submission{{Seq: 0, Cmd: core.Tick{Now: 0}}}); err != nil {
			t.Fatal(err)
		}
		if completed := <-req.reply; completed.err != nil || len(completed.results) != 1 || completed.results[0].Outcome == nil {
			t.Fatalf("canceled caller's admitted work = (%+v, %v)", completed.results, completed.err)
		}
		records := engine.Records(0, 1)
		if len(records) != 2 || records[0].Submission.Seq != 0 || records[1].Submission.Seq != 1 {
			t.Fatalf("admitted work changed after caller cancellation: %+v", records)
		}
		shutdownEngine(t, engine)
	})
}

func TestTerminationTimeoutAndRetryUseFakeTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var (
			mu       sync.Mutex
			attempts int
			firstAt  time.Time
			secondAt time.Time
		)
		terminator := terminatorFunc(func(ctx context.Context, _ core.Evictable) error {
			mu.Lock()
			attempts++
			current := attempts
			switch current {
			case 1:
				firstAt = time.Now()
				mu.Unlock()
				<-ctx.Done()
				return ctx.Err()
			default:
				secondAt = time.Now()
				mu.Unlock()
				return nil
			}
		})
		loadAttempts := func() (int, time.Time, time.Time) {
			mu.Lock()
			defer mu.Unlock()
			return attempts, firstAt, secondAt
		}
		config := testConfig(openTestJournal(t), terminator)
		config.TerminationTimeout = 5 * time.Second
		config.TerminationRetry = 7 * time.Second
		engine, err := NewFenced(config)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := engine.Submit(context.Background(), []Submission{
			{Seq: 0, Cmd: podAdd(0, 4)},
			{Seq: 1, Cmd: core.Drain{Pod: 0, Deadline: 20}},
		}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		initialAttempts, _, _ := loadAttempts()
		if initialAttempts != 1 {
			t.Fatalf("initial termination attempts = %d, want 1", initialAttempts)
		}
		time.Sleep(config.TerminationTimeout)
		synctest.Wait()
		time.Sleep(config.TerminationRetry)
		synctest.Wait()
		finalAttempts, observedFirst, observedSecond := loadAttempts()
		if finalAttempts != 2 {
			t.Fatalf("termination attempts = %d, want 2", finalAttempts)
		}
		if elapsed := observedSecond.Sub(observedFirst); elapsed != 12*time.Second {
			t.Fatalf("timeout plus retry delay = %v, want 12s", elapsed)
		}
		entries := engine.OperationalErrors()
		if len(entries) != 1 || entries[0].Attempts != 2 || entries[0].Pending || !errors.Is(entries[0].Cause, context.DeadlineExceeded) {
			t.Fatalf("timeout/retry operational view = %+v", entries)
		}
		shutdownEngine(t, engine)
	})
}

func TestShutdownReturnsAlignedPartialResultsForGap(t *testing.T) {
	engine, err := NewFenced(testConfig(openTestJournal(t), successfulTerminator()))
	if err != nil {
		t.Fatal(err)
	}
	type submitReply struct {
		results []Result
		err     error
	}
	replied := make(chan submitReply, 1)
	go func() {
		results, submitErr := engine.Submit(context.Background(), []Submission{
			{Seq: 0, Cmd: podAdd(0, 4)},
			{Seq: 2, Cmd: core.Tick{Now: 2}},
		})
		replied <- submitReply{results: results, err: submitErr}
	}()
	for engine.Snapshot().Version() != 1 {
		runtime.Gosched()
	}
	shutdownErr := engine.Shutdown(context.Background())
	if !errors.Is(shutdownErr, ErrSequenceGap) {
		t.Fatalf("shutdown error = %v", shutdownErr)
	}
	reply := <-replied
	if !errors.Is(reply.err, ErrSequenceGap) || len(reply.results) != 2 || reply.results[0].Outcome == nil || reply.results[1].Outcome != nil || reply.results[1].Err != nil {
		t.Fatalf("gap reply = (%+v, %v)", reply.results, reply.err)
	}
	if later, laterErr := engine.Submit(context.Background(), []Submission{{Seq: 1, Cmd: core.Tick{Now: 1}}}); later != nil || !errors.Is(laterErr, ErrClosed) {
		t.Fatalf("post-shutdown submission = (%+v, %v)", later, laterErr)
	}
}

func TestRecoverRepairsIncompleteTail(t *testing.T) {
	file := openTestJournal(t)
	config := testConfig(file, successfulTerminator())
	engine, err := NewFenced(config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Submit(context.Background(), []Submission{{Seq: 0, Cmd: podAdd(0, 4)}}); err != nil {
		t.Fatal(err)
	}
	shutdownEngine(t, engine)
	validBytes, err := file.Seek(0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte{0, 0}); err != nil {
		t.Fatal(err)
	}
	config.FirstSequence = 1
	recovered, result, err := RecoverFenced(config)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Truncated || result.ValidBytes != validBytes {
		t.Fatalf("repair result = %+v, want truncated at %d", result, validBytes)
	}
	stat, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if stat.Size() != validBytes {
		t.Fatalf("repaired size = %d, want %d", stat.Size(), validBytes)
	}
	shutdownEngine(t, recovered)
}

func TestInvalidLifecycleInputs(t *testing.T) {
	config := testConfig(openTestJournal(t), successfulTerminator())
	config.QueueCapacity = 0
	if engine, err := NewFenced(config); engine != nil || !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("invalid config = (%v, %v)", engine, err)
	}
	config.QueueCapacity = 1
	engine, err := NewFenced(config)
	if err != nil {
		t.Fatal(err)
	}
	var nilContext context.Context
	if results, submitErr := engine.Submit(nilContext, []Submission{{Seq: 0, Cmd: core.Tick{}}}); results != nil || !errors.Is(submitErr, ErrInvalidSubmission) {
		t.Fatalf("nil submit context = (%+v, %v)", results, submitErr)
	}
	if shutdownErr := engine.Shutdown(nilContext); !errors.Is(shutdownErr, ErrInvalidSubmission) {
		t.Fatalf("nil shutdown context = %v", shutdownErr)
	}
	shutdownEngine(t, engine)
}

func TestTerminationFailureRetryAndShutdownView(t *testing.T) {
	calls := make(chan core.PodID, 4)
	firstFailure := errors.New("substrate unavailable")
	var mu sync.Mutex
	attempt := 0
	terminator := terminatorFunc(func(_ context.Context, capability core.Evictable) error {
		mu.Lock()
		defer mu.Unlock()
		attempt++
		calls <- capability.PodID()
		if attempt == 1 {
			return firstFailure
		}
		return nil
	})
	config := testConfig(openTestJournal(t), terminator)
	config.TerminationRetry = time.Hour
	engine, err := NewFenced(config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Submit(context.Background(), []Submission{
		{Seq: 0, Cmd: podAdd(0, 4)},
		{Seq: 1, Cmd: core.Drain{Pod: 0, Deadline: 10}},
	}); err != nil {
		t.Fatal(err)
	}
	if pod := <-calls; pod != 0 {
		t.Fatalf("terminated pod %s", pod)
	}
	waitForOperational(t, engine, func(entries []OperationalError) bool {
		return len(entries) == 1 && entries[0].Pending && entries[0].Attempts == 1 && errors.Is(entries[0].Cause, firstFailure)
	})
	if _, err := engine.Submit(context.Background(), []Submission{{Seq: 2, Cmd: core.Tick{Now: 1}}}); err != nil {
		t.Fatal(err)
	}
	if pod := <-calls; pod != 0 {
		t.Fatalf("retried pod %s", pod)
	}
	waitForOperational(t, engine, func(entries []OperationalError) bool {
		return len(entries) == 1 && !entries[0].Pending && entries[0].Attempts == 2 && errors.Is(entries[0].Cause, firstFailure)
	})
	shutdownEngine(t, engine)
}

func TestTerminationWaitsForOriginatingRequestReplyAcrossRequests(t *testing.T) {
	calls := make(chan core.PodID, 1)
	terminator := terminatorFunc(func(_ context.Context, capability core.Evictable) error {
		calls <- capability.PodID()
		return nil
	})
	engine, err := NewFenced(testConfig(openTestJournal(t), terminator))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Submit(context.Background(), []Submission{{Seq: 0, Cmd: podAdd(0, 4)}}); err != nil {
		t.Fatal(err)
	}
	type submitReply struct {
		results []Result
		err     error
	}
	originReply := make(chan submitReply, 1)
	go func() {
		results, submitErr := engine.Submit(context.Background(), []Submission{
			{Seq: 1, Cmd: core.Drain{Pod: 0, Deadline: 10}},
			{Seq: 4, Cmd: core.Cordon{Pod: 0}},
		})
		originReply <- submitReply{results: results, err: submitErr}
	}()
	for engine.Snapshot().Version() != 2 {
		runtime.Gosched()
	}
	if _, err := engine.Submit(context.Background(), []Submission{{Seq: 2, Cmd: core.Heartbeat{Pod: 0, Epoch: 1, Deadline: 20}}}); err != nil {
		t.Fatal(err)
	}
	select {
	case pod := <-calls:
		t.Fatalf("termination of pod %s ran before the originating request reply was available", pod)
	default:
	}
	if _, err := engine.Submit(context.Background(), []Submission{{Seq: 3, Cmd: core.Heartbeat{Pod: 0, Epoch: 1, Deadline: 30}}}); err != nil {
		t.Fatal(err)
	}
	reply := <-originReply
	if reply.err != nil || len(reply.results) != 2 {
		t.Fatalf("origin reply = (%+v, %v)", reply.results, reply.err)
	}
	if pod := <-calls; pod != 0 {
		t.Fatalf("terminated pod %s", pod)
	}
	shutdownEngine(t, engine)
}

func TestGreatestTerminationOriginIsIndependentOfEligibilityOrder(t *testing.T) {
	state, _, _, err := (&core.State{}).Apply(podAdd(0, 4))
	if err != nil {
		t.Fatal(err)
	}
	_, _, effect, err := state.Apply(core.Drain{Pod: 0, Deadline: 10})
	if err != nil || len(effect.Terminate) != 1 {
		t.Fatalf("derive capability = (%+v, %v)", effect, err)
	}
	origins := greatestEligibleOrigins([]eligibleEffect{
		{sequence: 9, terminate: effect.Terminate},
		{sequence: 3, terminate: effect.Terminate},
		{sequence: 7, terminate: effect.Terminate},
	})
	if got := origins[0]; got != 9 {
		t.Fatalf("greatest origin = %d, want 9", got)
	}
}

func TestRecoveryTerminatesPodsAscendingWithGreatestOriginsAndDedupe(t *testing.T) {
	file := openTestJournal(t)
	config := testConfig(file, successfulTerminator())
	engine, err := NewFenced(config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Submit(context.Background(), []Submission{
		{Seq: 0, Cmd: podAdd(0, 4)},
		{Seq: 1, Cmd: podAdd(1, 4)},
		{Seq: 2, Cmd: core.Drain{Pod: 0, Deadline: 20}},
		{Seq: 3, Cmd: core.Tick{Now: 1}},
		{Seq: 4, Cmd: core.Drain{Pod: 1, Deadline: 20}},
	}); err != nil {
		t.Fatal(err)
	}
	shutdownEngine(t, engine)

	calls := make(chan core.PodID, 4)
	failure := errors.New("recovery termination failure")
	recoveryTerminator := terminatorFunc(func(_ context.Context, capability core.Evictable) error {
		calls <- capability.PodID()
		return failure
	})
	config.FirstSequence = 5
	config.Terminator = recoveryTerminator
	config.TerminationRetry = time.Hour
	recovered, _, err := RecoverFenced(config)
	if err != nil {
		t.Fatal(err)
	}
	if first, second := <-calls, <-calls; first != 0 || second != 1 {
		t.Fatalf("recovery termination order = [%s %s], want [0 1]", first, second)
	}
	waitForOperational(t, recovered, func(entries []OperationalError) bool {
		return len(entries) == 2 && entries[0].Attempts == 1 && entries[1].Attempts == 1
	})
	entries := recovered.OperationalErrors()
	if entries[0].Pod != 0 || entries[0].Seq != 3 || entries[1].Pod != 1 || entries[1].Seq != 4 {
		t.Fatalf("recovery operational origins = %+v", entries)
	}
	select {
	case duplicate := <-calls:
		t.Fatalf("recovery scheduled duplicate pod %s before retry", duplicate)
	default:
	}
	shutdownEngine(t, recovered)
}

func TestShutdownCancellationCannotRestorePendingOperationalEntry(t *testing.T) {
	firstFailure := errors.New("first failure")
	started := make(chan int, 2)
	var mu sync.Mutex
	attempt := 0
	terminator := terminatorFunc(func(ctx context.Context, _ core.Evictable) error {
		mu.Lock()
		attempt++
		current := attempt
		mu.Unlock()
		started <- current
		if current == 1 {
			return firstFailure
		}
		<-ctx.Done()
		return ctx.Err()
	})
	config := testConfig(openTestJournal(t), terminator)
	config.TerminationRetry = time.Hour
	engine, err := NewFenced(config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Submit(context.Background(), []Submission{
		{Seq: 0, Cmd: podAdd(0, 4)},
		{Seq: 1, Cmd: core.Drain{Pod: 0, Deadline: 10}},
	}); err != nil {
		t.Fatal(err)
	}
	if got := <-started; got != 1 {
		t.Fatalf("first attempt = %d", got)
	}
	waitForOperational(t, engine, func(entries []OperationalError) bool {
		return len(entries) == 1 && entries[0].Pending
	})
	if _, err := engine.Submit(context.Background(), []Submission{{Seq: 2, Cmd: core.Tick{Now: 1}}}); err != nil {
		t.Fatal(err)
	}
	if got := <-started; got != 2 {
		t.Fatalf("second attempt = %d", got)
	}
	shutdownEngine(t, engine)
	entries := engine.OperationalErrors()
	if len(entries) != 1 || entries[0].Pending || entries[0].Attempts != 1 || !errors.Is(entries[0].Cause, firstFailure) {
		t.Fatalf("shutdown operational entry = %+v", entries)
	}
}

func TestCompletedOperationalFailureIsDeliveredBeforeEffectWorkerStops(t *testing.T) {
	store := &blockingSyncStore{
		File:    openTestJournal(t),
		blockAt: 4,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	failure := errors.New("completed substrate failure")
	attemptStarted := make(chan struct{})
	allowFailure := make(chan struct{})
	returning := make(chan struct{})
	var attemptMu sync.Mutex
	attempt := 0
	terminator := terminatorFunc(func(ctx context.Context, _ core.Evictable) error {
		attemptMu.Lock()
		attempt++
		current := attempt
		attemptMu.Unlock()
		if current != 1 {
			<-ctx.Done()
			return ctx.Err()
		}
		close(attemptStarted)
		<-allowFailure
		close(returning)
		return failure
	})
	config := testConfig(store, terminator)
	config.TerminationRetry = time.Hour
	engine, err := NewFenced(config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Submit(context.Background(), []Submission{
		{Seq: 0, Cmd: podAdd(0, 4)},
		{Seq: 1, Cmd: core.Drain{Pod: 0, Deadline: 10}},
	}); err != nil {
		t.Fatal(err)
	}
	<-attemptStarted
	tickReply := make(chan error, 1)
	go func() {
		_, submitErr := engine.Submit(context.Background(), []Submission{{Seq: 2, Cmd: core.Heartbeat{Pod: 0, Epoch: 1, Deadline: 20}}})
		tickReply <- submitErr
	}()
	<-store.entered
	shutdownReply := make(chan error, 1)
	go func() { shutdownReply <- engine.Shutdown(context.Background()) }()
	for !engine.stopping.Load() {
		runtime.Gosched()
	}
	close(allowFailure)
	<-returning
	close(store.release)
	if err := <-tickReply; err != nil {
		t.Fatalf("blocking submission: %v", err)
	}
	if err := <-shutdownReply; err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	entries := engine.OperationalErrors()
	if len(entries) != 1 || entries[0].Attempts != 1 || entries[0].Pending || !errors.Is(entries[0].Cause, failure) {
		t.Fatalf("completed failure was not retained: %+v", entries)
	}
}

func TestShutdownRetainsInflightFailureWithoutStartingNextReadyPod(t *testing.T) {
	failure := errors.New("completed during shutdown")
	calls := make(chan core.PodID, 2)
	terminator := terminatorFunc(func(ctx context.Context, capability core.Evictable) error {
		calls <- capability.PodID()
		if capability.PodID() != 0 {
			return errors.New("unexpected second pod call")
		}
		<-ctx.Done()
		return failure
	})
	engine, err := NewFenced(testConfig(openTestJournal(t), terminator))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Submit(context.Background(), []Submission{
		{Seq: 0, Cmd: podAdd(0, 4)},
		{Seq: 1, Cmd: podAdd(1, 4)},
		{Seq: 2, Cmd: core.Drain{Pod: 0, Deadline: 20}},
		{Seq: 3, Cmd: core.Drain{Pod: 1, Deadline: 20}},
	}); err != nil {
		t.Fatal(err)
	}
	if first := <-calls; first != 0 {
		t.Fatalf("first ready pod = %s, want 0", first)
	}
	shutdownEngine(t, engine)
	select {
	case pod := <-calls:
		t.Fatalf("pod %s started after lifecycle cancellation", pod)
	default:
	}
	entries := engine.OperationalErrors()
	if len(entries) != 1 || entries[0].Pod != 0 || entries[0].Attempts != 1 || entries[0].Pending || !errors.Is(entries[0].Cause, failure) {
		t.Fatalf("in-flight shutdown failure = %+v", entries)
	}
}

func waitForOperational(t *testing.T, engine *Fenced, predicate func([]OperationalError) bool) {
	t.Helper()
	for range 100_000 {
		if predicate(engine.OperationalErrors()) {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("operational state did not converge: %+v", engine.OperationalErrors())
}

func TestRecordsAreDeepCloned(t *testing.T) {
	engine, err := NewFenced(testConfig(openTestJournal(t), successfulTerminator()))
	if err != nil {
		t.Fatal(err)
	}
	allocate := core.Allocate{
		Key:         core.IdempotencyKey{1},
		Session:     0,
		SessionName: "session-0",
		Fleet:       0,
		Seats:       1,
		Players:     []core.PlayerID{0},
		PlayerNames: []string{"player-0"},
		Deadline:    10,
	}
	if _, err := engine.Submit(context.Background(), []Submission{{Seq: 0, Cmd: podAdd(0, 4)}, {Seq: 1, Cmd: allocate}}); err != nil {
		t.Fatal(err)
	}
	first := engine.Records(1, 1)
	command := first[0].Submission.Cmd.(core.Allocate)
	command.Players[0] = 99
	command.PlayerNames[0] = "changed"
	first[0].Result.Effect.Placed[0].Players[0] = 99
	second := engine.Records(1, 1)
	stable := second[0].Submission.Cmd.(core.Allocate)
	if stable.Players[0] != 0 || stable.PlayerNames[0] != "player-0" || second[0].Result.Effect.Placed[0].Players[0] != 0 {
		t.Fatalf("record clone leaked mutation: %+v", second[0])
	}
	shutdownEngine(t, engine)
}
