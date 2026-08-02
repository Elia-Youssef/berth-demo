package engine

import (
	"context"
	"errors"
	"io"
	"runtime"
	"strconv"
	"testing"

	"github.com/Elia-Youssef/berth-demo/internal/core"
	"github.com/Elia-Youssef/berth-demo/internal/journal"
)

func TestNaivePublishesStaleWindowAtOneProcessor(t *testing.T) {
	previous := runtime.GOMAXPROCS(1)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })

	naive, file := openNaiveControl(t)
	defer shutdownNaive(t, naive)
	for _, submission := range naiveControlPrefix() {
		results, err := naive.Submit(context.Background(), []Submission{submission})
		if err != nil || len(results) != 1 || results[0].Err != nil || results[0].Outcome == nil {
			t.Fatalf("prefix sequence %d = (%+v, %v)", submission.Seq, results, err)
		}
	}

	first := make(chan submitResult, 1)
	second := make(chan submitResult, 1)
	start := make(chan struct{})
	go submitNaive(start, naive, naiveWindowFirst(), first)
	go submitNaive(start, naive, naiveWindowSecond(), second)
	close(start)
	firstResult := <-first
	secondResult := <-second
	for _, result := range []submitResult{firstResult, secondResult} {
		if result.err != nil || len(result.results) != 1 || result.results[0].Err != nil || result.results[0].Outcome == nil {
			t.Fatalf("window sequence = (%+v, %v)", result.results, result.err)
		}
	}

	lost := naive.LostUpdate()
	if lost == nil || lost.Seq != 6 || lost.SnapshotVersion != 5 || lost.HeadVersion != 6 || lost.CandidateVersion != 6 {
		t.Fatalf("lost update = %#v", lost)
	}
	head := naive.Snapshot()
	if head == nil || head.Version() != 6 {
		t.Fatalf("window head = %#v", head)
	}
	sessions := head.Sessions()
	if len(sessions) != 1 || sessions[0].ID != 1 || sessions[0].ClaimedSeats != 4 {
		t.Fatalf("published session accounting = %#v", sessions)
	}
	atVersion, found := naive.SnapshotAt(6)
	if !found || atVersion != head {
		t.Fatalf("snapshot at stale version = (%#v, %t), want final published head", atVersion, found)
	}

	retry := naiveWindowRetry()
	results, err := naive.Submit(context.Background(), []Submission{retry})
	if err != nil || len(results) != 1 || results[0].Err != nil || results[0].Outcome == nil || !results[0].Effect.Replayed {
		t.Fatalf("retry sequence %d = (%+v, %v)", retry.Seq, results, err)
	}
	records := naive.Records(0, 7)
	if len(records) != 8 {
		t.Fatalf("records = %d, want 8", len(records))
	}
	for sequence, record := range records {
		if record.Submission.Seq != uint64(sequence) {
			t.Fatalf("record %d sequence = %d", sequence, record.Submission.Seq)
		}
	}
	if record := records[5]; record.Version != 6 || record.Result.Outcome == nil || record.Result.Outcome.Session != 0 {
		t.Fatalf("first stale record = %#v", record)
	}
	if record := records[6]; record.Version != 6 || record.Result.Outcome == nil || record.Result.Outcome.Session != 1 {
		t.Fatalf("second stale record = %#v", record)
	}
	if record := records[7]; !record.Result.Effect.Replayed || record.Version != 7 {
		t.Fatalf("retry record = %#v", record)
	}

	if _, err := file.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	read, err := journal.ReadAll(file)
	if err != nil || len(read.Frames) != 8 || read.Frames[5].Seq != 5 || read.Frames[6].Seq != 6 || read.Frames[7].Seq != 7 {
		t.Fatalf("journal = (%#v, %v)", read, err)
	}
}

func TestNaiveRejectsInvalidConfigAndPreservesCanceledAdmission(t *testing.T) {
	file := openTestJournal(t)
	for _, config := range []NaiveConfig{
		{Journal: nil, FirstSequence: 0, Window: NaiveWindow{First: 5, Second: 6}},
		{Journal: file, FirstSequence: 0, Window: NaiveWindow{First: 6, Second: 5}},
		{Journal: file, FirstSequence: 0, Window: NaiveWindow{First: 5, Second: 7}},
		{Journal: file, FirstSequence: 6, Window: NaiveWindow{First: 5, Second: 6}},
	} {
		if naive, err := NewNaive(config); naive != nil || !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("NewNaive(%+v) = (%v, %v)", config, naive, err)
		}
	}

	naive, _ := openNaiveControl(t)
	defer shutdownNaive(t, naive)
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := naive.Submit(canceled, []Submission{naiveControlPrefix()[0]}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled admission error = %v", err)
	}
	if naive.Snapshot().Version() != 0 || len(naive.Records(0, 0)) != 0 {
		t.Fatal("canceled admission changed the published view")
	}
	if _, err := naive.Submit(context.Background(), []Submission{{Seq: 1, Cmd: naiveControlPrefix()[0].Cmd}}); !errors.Is(err, ErrReorderWindow) {
		t.Fatalf("future sequence error = %v", err)
	}
	if _, err := naive.Submit(context.Background(), []Submission{naiveControlPrefix()[0]}); err != nil {
		t.Fatalf("first exact sequence: %v", err)
	}
	if _, err := naive.Submit(context.Background(), []Submission{naiveWindowFirst(), naiveWindowSecond()}); !errors.Is(err, ErrInvalidSubmission) {
		t.Fatalf("same-batch window error = %v", err)
	}
}

func TestNaiveShutdownAbortsIncompleteWindow(t *testing.T) {
	naive, _ := openNaiveControl(t)
	for _, submission := range naiveControlPrefix() {
		if _, err := naive.Submit(context.Background(), []Submission{submission}); err != nil {
			t.Fatalf("prefix sequence %d: %v", submission.Seq, err)
		}
	}

	result := make(chan submitResult, 1)
	go submitNaive(nil, naive, naiveWindowFirst(), result)
	for {
		naive.mu.Lock()
		active := naive.window != nil
		naive.mu.Unlock()
		if active {
			break
		}
		runtime.Gosched()
	}
	if err := naive.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown = %v", err)
	}
	blocked := <-result
	if !errors.Is(blocked.err, ErrClosed) {
		t.Fatalf("blocked window result = (%+v, %v)", blocked.results, blocked.err)
	}
	if naive.Snapshot().Version() != 5 || len(naive.Records(5, 5)) != 0 {
		t.Fatal("aborted window changed the published history")
	}
	if _, err := naive.Submit(context.Background(), []Submission{naiveWindowSecond()}); !errors.Is(err, ErrClosed) {
		t.Fatalf("post-shutdown submit = %v", err)
	}
}

func TestNaiveCanceledFirstWindowRollsBackForRetry(t *testing.T) {
	naive, _ := openNaiveControl(t)
	defer shutdownNaive(t, naive)
	seedNaivePrefix(t, naive)

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan submitResult, 1)
	go func() {
		results, err := naive.Submit(ctx, []Submission{naiveWindowFirst()})
		result <- submitResult{results: results, err: err}
	}()
	waitForNaiveWindow(t, naive, 1)
	cancel()
	blocked := <-result
	if !errors.Is(blocked.err, context.Canceled) {
		t.Fatalf("canceled first window result = (%+v, %v)", blocked.results, blocked.err)
	}
	if naive.Snapshot().Version() != 5 || len(naive.Records(5, 5)) != 0 {
		t.Fatal("canceled incomplete window changed published state")
	}
	naive.mu.Lock()
	expected, active := naive.expected, naive.window
	naive.mu.Unlock()
	if expected != 5 || active != nil {
		t.Fatalf("canceled window state = (expected=%d, active=%#v)", expected, active)
	}

	first := make(chan submitResult, 1)
	second := make(chan submitResult, 1)
	start := make(chan struct{})
	go submitNaive(start, naive, naiveWindowFirst(), first)
	go submitNaive(start, naive, naiveWindowSecond(), second)
	close(start)
	for _, retried := range []submitResult{<-first, <-second} {
		if retried.err != nil || len(retried.results) != 1 || retried.results[0].Err != nil {
			t.Fatalf("retried window result = (%+v, %v)", retried.results, retried.err)
		}
	}
	if lost := naive.LostUpdate(); lost == nil || lost.Seq != 6 {
		t.Fatalf("retry lost update = %#v", lost)
	}
}

func TestNaiveEarlySecondObservesFirstWindowAbort(t *testing.T) {
	naive, _ := openNaiveControl(t)
	defer shutdownNaive(t, naive)
	seedNaivePrefix(t, naive)

	ready := naive.windowReady
	second := make(chan error, 1)
	go func() {
		<-ready.signal
		_, err := naive.admitWindowSecond(context.Background(), naiveWindowSecond(), ready.window)
		second <- err
	}()

	naive.mu.Lock()
	base := naive.view.Load().head
	window := newNaiveWindow(naive.config.Window, base)
	naive.window = window
	ready.window = window
	close(ready.signal)
	naive.advanceExpected()
	naive.abortWindowLocked(window, context.Canceled)
	naive.mu.Unlock()

	if err := <-second; !errors.Is(err, context.Canceled) {
		t.Fatalf("early second result = %v", err)
	}
	if naive.Snapshot().Version() != 5 || len(naive.Records(5, 6)) != 0 {
		t.Fatal("aborted early-second window changed published state")
	}
	naive.mu.Lock()
	expected, active := naive.expected, naive.window
	naive.mu.Unlock()
	if expected != 5 || active != nil {
		t.Fatalf("aborted early-second state = (expected=%d, active=%#v)", expected, active)
	}
}

func TestNaiveShutdownAndCancellationRaceBeforeWindowRendezvous(t *testing.T) {
	for iteration := 0; iteration < 25; iteration++ {
		naive, _ := openNaiveControl(t)
		seedNaivePrefix(t, naive)
		ctx, cancel := context.WithCancel(context.Background())
		first := make(chan submitResult, 1)
		go func() {
			results, err := naive.Submit(ctx, []Submission{naiveWindowFirst()})
			first <- submitResult{results: results, err: err}
		}()
		waitForNaiveWindow(t, naive, 1)

		start := make(chan struct{})
		shutdown := make(chan error, 1)
		go func() {
			<-start
			shutdown <- naive.Shutdown(context.Background())
		}()
		go func() {
			<-start
			cancel()
		}()
		close(start)
		result := <-first
		if !errors.Is(result.err, context.Canceled) && !errors.Is(result.err, ErrClosed) {
			t.Fatalf("iteration %d first result = (%+v, %v)", iteration, result.results, result.err)
		}
		if err := <-shutdown; err != nil {
			t.Fatalf("iteration %d shutdown = %v", iteration, err)
		}
		if naive.Snapshot().Version() != 5 || len(naive.Records(5, 5)) != 0 {
			t.Fatalf("iteration %d changed published state", iteration)
		}
	}
}

type submitResult struct {
	results []Result
	err     error
}

func submitNaive(start <-chan struct{}, naive *Naive, submission Submission, result chan<- submitResult) {
	if start != nil {
		<-start
	}
	results, err := naive.Submit(context.Background(), []Submission{submission})
	result <- submitResult{results: results, err: err}
}

func seedNaivePrefix(t *testing.T, naive *Naive) {
	t.Helper()
	for _, submission := range naiveControlPrefix() {
		results, err := naive.Submit(context.Background(), []Submission{submission})
		if err != nil || len(results) != 1 || results[0].Err != nil {
			t.Fatalf("prefix sequence %d = (%+v, %v)", submission.Seq, results, err)
		}
	}
}

func waitForNaiveWindow(t *testing.T, naive *Naive, arrived uint8) {
	t.Helper()
	for {
		naive.mu.Lock()
		window := naive.window
		found := window != nil && window.arrived == arrived
		naive.mu.Unlock()
		if found {
			return
		}
		runtime.Gosched()
	}
}

func openNaiveControl(t *testing.T) (*Naive, JournalStore) {
	t.Helper()
	file := openTestJournal(t)
	naive, err := NewNaive(NaiveConfig{
		Journal: file, FirstSequence: 0, Window: NaiveWindow{First: 5, Second: 6},
	})
	if err != nil {
		t.Fatal(err)
	}
	return naive, file
}

func shutdownNaive(t *testing.T, naive *Naive) {
	t.Helper()
	if err := naive.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown naive: %v", err)
	}
}

func naiveControlPrefix() []Submission {
	return []Submission{
		{Seq: 0, Cmd: core.PodAdd{Pod: 0, PodName: "pod-0", Fleet: 0, FleetName: "fleet", Capacity: 6, Node: 0}},
		{Seq: 1, Cmd: controlAllocate(1, 0, "first", 4, 0)},
		{Seq: 2, Cmd: core.Release{Session: 0}},
		{Seq: 3, Cmd: controlAllocate(2, 1, "second", 4, 4)},
		{Seq: 4, Cmd: core.Release{Session: 1}},
	}
}

func naiveWindowFirst() Submission {
	return Submission{Seq: 5, Cmd: controlAllocate(3, 0, "first", 4, 0)}
}

func naiveWindowSecond() Submission {
	return Submission{Seq: 6, Cmd: controlAllocate(4, 1, "second", 4, 4)}
}

func naiveWindowRetry() Submission {
	return Submission{Seq: 7, Cmd: controlAllocate(4, 1, "second", 4, 4)}
}

func controlAllocate(keyByte byte, session uint32, name string, seats uint16, firstPlayer uint32) core.Allocate {
	players := make([]core.PlayerID, seats)
	names := make([]string, seats)
	for index := range players {
		players[index] = core.PlayerID(firstPlayer + uint32(index))
		names[index] = name + "-player-" + strconv.Itoa(index+1)
	}
	key := core.IdempotencyKey{keyByte}
	return core.Allocate{
		Key:         key,
		Session:     core.SessionID(session),
		SessionName: name,
		Fleet:       0,
		Seats:       seats,
		Players:     players,
		PlayerNames: names,
		Deadline:    100,
	}
}
