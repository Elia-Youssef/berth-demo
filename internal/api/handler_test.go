package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Elia-Youssef/berth-demo/internal/core"
	"github.com/Elia-Youssef/berth-demo/internal/engine"
)

type testTerminator struct{}

func (testTerminator) Terminate(context.Context, core.Evictable) error { return nil }

func newHandlerFixture(t *testing.T) (*Handler, *engine.Fenced) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "api.journal")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	fenced, err := engine.NewFenced(engine.Config{
		Journal: file, FirstSequence: 0, Terminator: testTerminator{}, QueueCapacity: 16,
		ReorderWindow: 8192, BatchSize: 8, BatchWait: 0,
		TerminationRetry: time.Second, TerminationTimeout: time.Second,
	})
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	handler, err := NewHandler(HandlerConfig{Engine: fenced, Decoder: NewDecoder(0)})
	if err != nil {
		_ = fenced.Shutdown(context.Background())
		_ = file.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := handler.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown handler: %v", err)
		}
		if err := fenced.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown engine: %v", err)
		}
		if err := file.Close(); err != nil {
			t.Errorf("close journal: %v", err)
		}
	})
	return handler, fenced
}

func TestHandlerValidatesAndCopiesHistoryDivergence(t *testing.T) {
	_, fenced := newHandlerFixture(t)
	for _, divergence := range []*HistoryDivergence{
		{Version: 1, Sequence: 6, Capacity: 4, Issued: 5},
		{Version: 0, Sequence: 6, Capacity: 4, Issued: 4},
	} {
		if handler, err := NewHandler(HandlerConfig{Engine: fenced, Decoder: NewDecoder(0), HistoryDivergence: divergence}); handler != nil || !errors.Is(err, ErrInvalidHandlerConfig) {
			t.Fatalf("NewHandler(%#v) = (%v, %v), want ErrInvalidHandlerConfig", divergence, handler, err)
		}
	}

	divergence := &HistoryDivergence{Version: 0, Sequence: 6, Capacity: 4, Issued: 5}
	decoder := NewDecoder(0)
	handler, err := NewHandler(HandlerConfig{Engine: fenced, Decoder: decoder, HistoryDivergence: divergence})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if shutdownErr := handler.Shutdown(context.Background()); shutdownErr != nil {
			t.Errorf("shutdown history handler: %v", shutdownErr)
		}
	})
	divergence.Issued = 99
	response := performRequest(handler, http.MethodGet, "/api/v1/state", "", "")
	var state stateEnvelope
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &state) != nil {
		t.Fatalf("history state response = %d %s", response.Code, response.Body.String())
	}
	if got, want := state.Presentation.ReconciliationLine, "DIVERGED at seq 6 — 5 seats issued against capacity 4"; got != want {
		t.Fatalf("reconciliation line = %q, want %q", got, want)
	}
	command := performRequest(handler, http.MethodPost, "/api/v1/commands", `[{"at":0,"kind":"pod-add","pod":"extra","fleet":"extra","capacity":1,"node":1}]`, "application/json")
	var problem problemWire
	if command.Code != http.StatusServiceUnavailable || json.Unmarshal(command.Body.Bytes(), &problem) != nil || problem.Code != "engine-unavailable" {
		t.Fatalf("history command response = %d %s", command.Code, command.Body.String())
	}
	if decoder.nextSequence != 0 || len(decoder.pods) != 0 || len(decoder.fleets) != 0 {
		t.Fatalf("history command advanced decoder: %#v", decoder)
	}
	reads := performRequest(handler, http.MethodGet, "/api/v1/state", "", "")
	if reads.Code != http.StatusOK {
		t.Fatalf("history read after command = %d %s", reads.Code, reads.Body.String())
	}
}

func TestDefaultClosedEngineSubmissionClosesHandlerAdmission(t *testing.T) {
	handler, fenced := newHandlerFixture(t)
	if err := fenced.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	command := performRequest(handler, http.MethodPost, "/api/v1/commands", `[{"at":0,"kind":"pod-add","pod":"pod-0","fleet":"fleet-0","capacity":1,"node":0}]`, "application/json")
	var problem problemWire
	if command.Code != http.StatusServiceUnavailable || json.Unmarshal(command.Body.Bytes(), &problem) != nil || problem.Code != "engine-unavailable" {
		t.Fatalf("closed engine command response = %d %s", command.Code, command.Body.String())
	}
	reads := performRequest(handler, http.MethodGet, "/api/v1/state", "", "")
	if reads.Code != http.StatusServiceUnavailable {
		t.Fatalf("default read after closed-engine submission = %d %s", reads.Code, reads.Body.String())
	}
	if err := json.Unmarshal(reads.Body.Bytes(), &problem); err != nil || problem.Code != "handler-closed" {
		t.Fatalf("closed handler problem = %s, %v", reads.Body.String(), err)
	}
}

func performRequest(handler http.Handler, method, target, body, contentType string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, target, strings.NewReader(body))
	if contentType != "" {
		request.Header.Set("Content-Type", contentType)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

func TestHandlerEndToEndRoutesAndWireShapes(t *testing.T) {
	handler, _ := newHandlerFixture(t)

	health := performRequest(handler, http.MethodGet, "/healthz", "", "")
	if health.Code != http.StatusOK || health.Body.Len() != 0 {
		t.Fatalf("health response = %d %q", health.Code, health.Body.String())
	}
	empty := performRequest(handler, http.MethodPost, "/api/v1/commands", `[]`, "application/json")
	var emptyBody commandResponseWire
	if empty.Code != http.StatusOK || json.Unmarshal(empty.Body.Bytes(), &emptyBody) != nil || emptyBody.Version != "0" || len(emptyBody.Results) != 0 {
		t.Fatalf("empty command array = %d %s", empty.Code, empty.Body.String())
	}

	initial := performRequest(handler, http.MethodGet, "/api/v1/state?at=0", "", "")
	if initial.Code != http.StatusOK || initial.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("initial state response = %d %s", initial.Code, initial.Body.String())
	}
	var zero stateEnvelope
	if err := json.Unmarshal(initial.Body.Bytes(), &zero); err != nil {
		t.Fatal(err)
	}
	if zero.Version != "0" || len(zero.Pods) != 0 || len(zero.Sessions) != 0 || !validFingerprint(zero.Fingerprint) {
		t.Fatalf("initial state = %#v", zero)
	}

	pods := performRequest(handler, http.MethodPost, "/api/v1/commands", `[
		{"at":0,"kind":"pod-add","pod":"pod-zero","fleet":"fleet-zero","capacity":2,"node":7},
		{"at":0,"kind":"pod-add","pod":"pod-one","fleet":"fleet-zero","capacity":2,"node":8}
	]`, "application/json; charset=utf-8")
	if pods.Code != http.StatusOK {
		t.Fatalf("pod commands = %d %s", pods.Code, pods.Body.String())
	}
	var podResponse commandResponseWire
	if err := json.Unmarshal(pods.Body.Bytes(), &podResponse); err != nil {
		t.Fatal(err)
	}
	if podResponse.Version != "2" || len(podResponse.Results) != 2 || podResponse.Results[0].Submissions[0].Sequence != "0" {
		t.Fatalf("pod response = %#v", podResponse)
	}

	allocation := performRequest(handler, http.MethodPost, "/api/v1/commands", `[
		{"at":0,"kind":"allocate","key":"00000000000000000000000000000001","session":"room-zero","fleet":"fleet-zero","players":["player-zero"],"seats":1,"deadline":9}
	]`, "application/json")
	if allocation.Code != http.StatusOK {
		t.Fatalf("allocation = %d %s", allocation.Code, allocation.Body.String())
	}
	var allocationResponse commandResponseWire
	if err := json.Unmarshal(allocation.Body.Bytes(), &allocationResponse); err != nil {
		t.Fatal(err)
	}
	result := allocationResponse.Results[0].Submissions[0]
	if result.Sequence != "2" || !result.Accepted || result.Outcome == nil || result.Outcome.Version != "3" || len(result.Effect.Candidates) != 2 {
		t.Fatalf("allocation result = %#v", result)
	}

	current := performRequest(handler, http.MethodGet, "/api/v1/state", "", "")
	var state stateEnvelope
	if current.Code != http.StatusOK || json.Unmarshal(current.Body.Bytes(), &state) != nil {
		t.Fatalf("current state = %d %s", current.Code, current.Body.String())
	}
	if state.Version != "3" || len(state.Fleets) != 1 || len(state.Pods) != 2 || len(state.Sessions) != 1 || state.Pods[0].Occupancy.Reserved != 1 {
		t.Fatalf("current state = %#v", state)
	}

	waterfall := performRequest(handler, http.MethodGet, "/api/v1/allocations/room-zero", "", "")
	if waterfall.Code != http.StatusOK {
		t.Fatalf("waterfall = %d %s", waterfall.Code, waterfall.Body.String())
	}
	var waterfallBody waterfallEnvelope
	if err := json.Unmarshal(waterfall.Body.Bytes(), &waterfallBody); err != nil {
		t.Fatal(err)
	}
	if waterfallBody.Version != "3" || waterfallBody.Sequence != "2" || len(waterfallBody.Candidates) != 2 ||
		waterfallBody.Candidates[0].DecidedBy != "" || waterfallBody.Candidates[1].DecidedBy != "pod_id" {
		t.Fatalf("waterfall body = %#v", waterfallBody)
	}

	journal := performRequest(handler, http.MethodGet, "/api/v1/journal?from=2&to=2", "", "")
	if journal.Code != http.StatusOK {
		t.Fatalf("journal = %d %s", journal.Code, journal.Body.String())
	}
	var journalBody journalEnvelope
	if err := json.Unmarshal(journal.Body.Bytes(), &journalBody); err != nil {
		t.Fatal(err)
	}
	if journalBody.Version != "3" || len(journalBody.Records) != 1 || !journalBody.Records[0].Journaled ||
		journalBody.Records[0].Submission.Sequence != "2" {
		t.Fatalf("journal body = %#v", journalBody)
	}

	replay := performRequest(handler, http.MethodPost, "/api/v1/replay", "", "")
	if replay.Code != http.StatusOK {
		t.Fatalf("replay = %d %s", replay.Code, replay.Body.String())
	}
	var replayBody replayEnvelope
	if err := json.Unmarshal(replay.Body.Bytes(), &replayBody); err != nil {
		t.Fatal(err)
	}
	if !replayBody.Matches || replayBody.Records != 3 || replayBody.ReplayVersion != replayBody.Version ||
		replayBody.ReplayFingerprint != replayBody.Fingerprint || replayBody.Divergence != nil {
		t.Fatalf("replay body = %#v", replayBody)
	}

	confirm := performRequest(handler, http.MethodPost, "/api/v1/commands", `[{"at":0,"kind":"confirm","session":"room-zero"}]`, "application/json")
	if confirm.Code != http.StatusOK {
		t.Fatalf("confirm = %d %s", confirm.Code, confirm.Body.String())
	}
	rejected := performRequest(handler, http.MethodPost, "/api/v1/commands", `[{"at":0,"kind":"confirm","session":"room-zero"}]`, "application/json")
	if rejected.Code != http.StatusOK {
		t.Fatalf("domain rejection = %d %s", rejected.Code, rejected.Body.String())
	}
	var rejectedBody commandResponseWire
	if err := json.Unmarshal(rejected.Body.Bytes(), &rejectedBody); err != nil {
		t.Fatal(err)
	}
	rejection := rejectedBody.Results[0].Submissions[0]
	if rejection.Accepted || rejection.Rejection == nil || rejection.Rejection.Reason != core.InvalidTransition.String() || rejection.Version != "4" {
		t.Fatalf("domain rejection result = %#v", rejection)
	}
}

func TestHandlerStrictProblemsAndRanges(t *testing.T) {
	handler, _ := newHandlerFixture(t)
	tests := []struct {
		method      string
		target      string
		body        string
		contentType string
		status      int
		allow       string
	}{
		{http.MethodGet, "/missing", "", "", http.StatusNotFound, ""},
		{http.MethodGet, "/api/v1/state/", "", "", http.StatusNotFound, ""},
		{http.MethodPost, "/api/v1/state", "", "", http.StatusMethodNotAllowed, http.MethodGet},
		{http.MethodGet, "/api/v1/state?at=0&at=1", "", "", http.StatusBadRequest, ""},
		{http.MethodGet, "/api/v1/state?other=1", "", "", http.StatusBadRequest, ""},
		{http.MethodGet, "/api/v1/state?at=99", "", "", http.StatusNotFound, ""},
		{http.MethodGet, "/api/v1/journal?from=2&to=1", "", "", http.StatusBadRequest, ""},
		{http.MethodGet, "/api/v1/allocations/unknown", "", "", http.StatusNotFound, ""},
		{http.MethodPost, "/api/v1/replay", "x", "", http.StatusBadRequest, ""},
		{http.MethodPost, "/api/v1/commands", `[]`, "", http.StatusUnsupportedMediaType, ""},
		{http.MethodPost, "/api/v1/commands", `[{"kind":"tick","extra":true}]`, "application/json", http.StatusBadRequest, ""},
		{http.MethodPost, "/api/v1/commands", `null`, "application/json", http.StatusBadRequest, ""},
		{http.MethodPost, "/api/v1/commands", `[] []`, "application/json", http.StatusBadRequest, ""},
	}
	for _, test := range tests {
		response := performRequest(handler, test.method, test.target, test.body, test.contentType)
		if response.Code != test.status || response.Header().Get("Content-Type") != "application/problem+json" {
			t.Fatalf("%s %s = %d %s", test.method, test.target, response.Code, response.Body.String())
		}
		if response.Header().Get("Allow") != test.allow {
			t.Fatalf("%s %s Allow = %q, want %q", test.method, test.target, response.Header().Get("Allow"), test.allow)
		}
		var problem problemWire
		if err := json.Unmarshal(response.Body.Bytes(), &problem); err != nil || problem.Status != test.status || problem.Code == "" {
			t.Fatalf("problem = %#v, err=%v", problem, err)
		}
	}

	tooMany := make([]CommandInput, maxCommandInputs+1)
	encoded, err := json.Marshal(tooMany)
	if err != nil {
		t.Fatal(err)
	}
	response := performRequest(handler, http.MethodPost, "/api/v1/commands", string(encoded), "application/json")
	if response.Code != http.StatusBadRequest {
		t.Fatalf("too many inputs = %d %s", response.Code, response.Body.String())
	}

	oversized := `[` + strings.Repeat(" ", maxCommandBodyBytes) + `]`
	response = performRequest(handler, http.MethodPost, "/api/v1/commands", oversized, "application/json")
	if response.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body = %d %s", response.Code, response.Body.String())
	}
}

func TestNewHandlerRequiresConcreteDependencies(t *testing.T) {
	if _, err := NewHandler(HandlerConfig{}); !errors.Is(err, ErrInvalidHandlerConfig) {
		t.Fatalf("empty config error = %v", err)
	}
	var typedNil *engine.Fenced
	if _, err := NewHandler(HandlerConfig{Engine: typedNil, Decoder: NewDecoder(0)}); !errors.Is(err, ErrInvalidHandlerConfig) {
		t.Fatalf("typed-nil engine error = %v", err)
	}
}

type observingEngine struct {
	engine.Engine
	contexts chan error
	batches  chan int
}

func (e *observingEngine) Submit(ctx context.Context, submissions []engine.Submission) ([]engine.Result, error) {
	e.contexts <- ctx.Err()
	e.batches <- len(submissions)
	return e.Engine.Submit(ctx, submissions)
}

func TestHandlerUsesOneAtomicSubmitIndependentOfClientCancellation(t *testing.T) {
	baseHandler, fenced := newHandlerFixture(t)
	observed := &observingEngine{Engine: fenced, contexts: make(chan error, 1), batches: make(chan int, 1)}
	handler, err := NewHandler(HandlerConfig{Engine: observed, Decoder: NewDecoder(0)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := handler.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown observing handler: %v", err)
		}
	})
	_ = baseHandler

	clientContext, cancel := context.WithCancel(context.Background())
	cancel()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/commands", strings.NewReader(`[
		{"at":2,"kind":"pod-add","pod":"pod-zero","fleet":"fleet-zero","capacity":1},
		{"at":2,"kind":"cordon","pod":"pod-zero"}
	]`)).WithContext(clientContext)
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("canceled client response = %d %s", recorder.Code, recorder.Body.String())
	}
	if got := <-observed.contexts; got != nil {
		t.Fatalf("engine context inherited client cancellation: %v", got)
	}
	if got := <-observed.batches; got != 3 {
		t.Fatalf("atomic batch size = %d, want 3", got)
	}
	response := performRequest(handler, http.MethodPost, "/api/v1/commands", `[{"at":2,"kind":"uncordon","pod":"pod-zero"}]`, "application/json")
	if response.Code != http.StatusOK {
		t.Fatalf("follow-up sequence = %d %s", response.Code, response.Body.String())
	}
}

type blockingStreamWriter struct {
	header  http.Header
	started chan struct{}
	release chan struct{}
	writes  chan string
	once    sync.Once
}

func newBlockingStreamWriter() *blockingStreamWriter {
	return &blockingStreamWriter{
		header: make(http.Header), started: make(chan struct{}), release: make(chan struct{}), writes: make(chan string, 8),
	}
}

func (w *blockingStreamWriter) Header() http.Header { return w.header }
func (*blockingStreamWriter) WriteHeader(int)       {}
func (*blockingStreamWriter) Flush()                {}
func (w *blockingStreamWriter) Write(data []byte) (int, error) {
	w.once.Do(func() { close(w.started) })
	<-w.release
	w.writes <- string(append([]byte(nil), data...))
	return len(data), nil
}

func TestSlowSSESubscriberReceivesLatestWithoutBlockingCommands(t *testing.T) {
	handler, _ := newHandlerFixture(t)
	streamContext, cancelStream := context.WithCancel(context.Background())
	request := httptest.NewRequest(http.MethodGet, "/api/v1/stream", nil).WithContext(streamContext)
	writer := newBlockingStreamWriter()
	done := make(chan struct{})
	go func() {
		handler.ServeHTTP(writer, request)
		close(done)
	}()
	<-writer.started

	first := performRequest(handler, http.MethodPost, "/api/v1/commands", `[{"at":1,"kind":"tick"}]`, "application/json")
	second := performRequest(handler, http.MethodPost, "/api/v1/commands", `[{"at":2,"kind":"tick"}]`, "application/json")
	if first.Code != http.StatusOK || second.Code != http.StatusOK {
		t.Fatalf("commands behind slow stream = (%d, %d)", first.Code, second.Code)
	}
	close(writer.release)
	initialEvent := <-writer.writes
	latestEvent := <-writer.writes
	if !strings.Contains(initialEvent, "id: 0\n") {
		t.Fatalf("initial SSE event = %q", initialEvent)
	}
	if !strings.Contains(latestEvent, "id: 2\n") || strings.Contains(latestEvent, "id: 1\n") {
		t.Fatalf("latest SSE event = %q", latestEvent)
	}
	if writer.header.Get("Content-Type") != "text/event-stream" || writer.header.Get("Cache-Control") != "no-cache" {
		t.Fatalf("SSE headers = %#v", writer.header)
	}
	cancelStream()
	<-done
}

func TestHandlerShutdownCancelsStreamsAndClosesAdmission(t *testing.T) {
	handler, _ := newHandlerFixture(t)
	request := httptest.NewRequest(http.MethodGet, "/api/v1/stream", nil)
	writer := newSignalingStreamWriter()
	done := make(chan struct{})
	go func() {
		handler.ServeHTTP(writer, request)
		close(done)
	}()
	<-writer.flushed
	if err := handler.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-done
	closed := performRequest(handler, http.MethodGet, "/healthz", "", "")
	if closed.Code != http.StatusServiceUnavailable || closed.Header().Get("Content-Type") != "application/problem+json" {
		t.Fatalf("closed admission = %d %s", closed.Code, closed.Body.String())
	}
}

type gatedSubmitEngine struct {
	engine.Engine
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (e *gatedSubmitEngine) Submit(ctx context.Context, submissions []engine.Submission) ([]engine.Result, error) {
	e.once.Do(func() { close(e.entered) })
	select {
	case <-e.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return e.Engine.Submit(ctx, submissions)
}

func TestJournalAndReplayReadOneIngressConsistentView(t *testing.T) {
	baseHandler, fenced := newHandlerFixture(t)
	_ = baseHandler
	gated := &gatedSubmitEngine{Engine: fenced, entered: make(chan struct{}), release: make(chan struct{})}
	handler, err := NewHandler(HandlerConfig{Engine: gated, Decoder: NewDecoder(0)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := handler.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown gated handler: %v", err)
		}
	})

	commandResult := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		commandResult <- performRequest(handler, http.MethodPost, "/api/v1/commands", `[{"at":0,"kind":"tick"}]`, "application/json")
	}()
	<-gated.entered

	readStarted := make(chan struct{}, 2)
	journalResult := make(chan *httptest.ResponseRecorder, 1)
	replayResult := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		readStarted <- struct{}{}
		journalResult <- performRequest(handler, http.MethodGet, "/api/v1/journal", "", "")
	}()
	go func() {
		readStarted <- struct{}{}
		replayResult <- performRequest(handler, http.MethodPost, "/api/v1/replay", "", "")
	}()
	<-readStarted
	<-readStarted
	close(gated.release)

	command := <-commandResult
	journal := <-journalResult
	replay := <-replayResult
	if command.Code != http.StatusOK || journal.Code != http.StatusOK || replay.Code != http.StatusOK {
		t.Fatalf("responses = command %d, journal %d, replay %d", command.Code, journal.Code, replay.Code)
	}
	var journalBody journalEnvelope
	if err := json.Unmarshal(journal.Body.Bytes(), &journalBody); err != nil {
		t.Fatal(err)
	}
	if journalBody.Version != "1" || len(journalBody.Records) != 1 || journalBody.Records[0].Result.Version != "1" {
		t.Fatalf("journal view = %#v", journalBody)
	}
	var replayBody replayEnvelope
	if err := json.Unmarshal(replay.Body.Bytes(), &replayBody); err != nil {
		t.Fatal(err)
	}
	if replayBody.Version != "1" || replayBody.ReplayVersion != "1" || replayBody.Records != 1 || !replayBody.Matches {
		t.Fatalf("replay view = %#v", replayBody)
	}
}

type recordingStreamWriter struct {
	header http.Header
	writes chan string
}

func newRecordingStreamWriter() *recordingStreamWriter {
	return &recordingStreamWriter{header: make(http.Header), writes: make(chan string, 4)}
}

func (w *recordingStreamWriter) Header() http.Header { return w.header }
func (*recordingStreamWriter) WriteHeader(int)       {}
func (*recordingStreamWriter) Flush()                {}
func (w *recordingStreamWriter) Write(data []byte) (int, error) {
	w.writes <- string(append([]byte(nil), data...))
	return len(data), nil
}

func TestSSESnapshotAndSubscriptionCannotMissConcurrentPublication(t *testing.T) {
	baseHandler, fenced := newHandlerFixture(t)
	_ = baseHandler
	gated := &gatedSubmitEngine{Engine: fenced, entered: make(chan struct{}), release: make(chan struct{})}
	handler, err := NewHandler(HandlerConfig{Engine: gated, Decoder: NewDecoder(0)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := handler.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown snapshot-gated handler: %v", err)
		}
	})

	commandDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		commandDone <- performRequest(handler, http.MethodPost, "/api/v1/commands", `[{"at":0,"kind":"tick"}]`, "application/json")
	}()
	<-gated.entered

	streamContext, cancelStream := context.WithCancel(context.Background())
	writer := newRecordingStreamWriter()
	streamDone := make(chan struct{})
	go func() {
		handler.ServeHTTP(writer, httptest.NewRequest(http.MethodGet, "/api/v1/stream", nil).WithContext(streamContext))
		close(streamDone)
	}()
	initial := <-writer.writes
	if !strings.Contains(initial, "id: 0\n") {
		t.Fatalf("initial SSE event = %q", initial)
	}

	close(gated.release)
	if response := <-commandDone; response.Code != http.StatusOK {
		t.Fatalf("command response = %d %s", response.Code, response.Body.String())
	}
	latest := <-writer.writes
	if !strings.Contains(latest, "id: 1\n") {
		t.Fatalf("SSE event missed version 1: %q", latest)
	}
	cancelStream()
	<-streamDone
}

func TestSSECommittedSnapshotIsNotDuplicatedByDelayedPublication(t *testing.T) {
	handler, fenced := newHandlerFixture(t)
	results, err := fenced.Submit(context.Background(), []engine.Submission{{Seq: 0, Cmd: core.Tick{Now: 1}}})
	if err != nil || len(results) != 1 || results[0].Outcome == nil {
		t.Fatalf("seed committed head = (%#v, %v)", results, err)
	}

	id, slot, ok := handler.subscribe()
	if !ok {
		t.Fatal("subscribe returned no initial snapshot")
	}
	defer handler.unsubscribe(id)
	initial := <-slot
	if initial.Version() != 1 {
		t.Fatalf("initial version = %d, want 1", initial.Version())
	}

	// Model Submit having committed version 1 before returning to the command handler,
	// with the subscriber consuming its snapshot before delayed HTTP publication.
	handler.publish(fenced.Snapshot())
	select {
	case duplicate := <-slot:
		t.Fatalf("duplicate SSE version = %d", duplicate.Version())
	default:
	}
}

func TestHandlerShutdownDeadlineDoesNotReopenAdmission(t *testing.T) {
	handler, _ := newHandlerFixture(t)
	writer := newBlockingStreamWriter()
	streamDone := make(chan struct{})
	go func() {
		handler.ServeHTTP(writer, httptest.NewRequest(http.MethodGet, "/api/v1/stream", nil))
		close(streamDone)
	}()
	<-writer.started

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := handler.Shutdown(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("first shutdown error = %v", err)
	}
	closed := performRequest(handler, http.MethodGet, "/healthz", "", "")
	if closed.Code != http.StatusServiceUnavailable {
		t.Fatalf("admission reopened after canceled wait: %d %s", closed.Code, closed.Body.String())
	}
	close(writer.release)
	<-streamDone
	if err := handler.Shutdown(context.Background()); err != nil {
		t.Fatalf("second shutdown: %v", err)
	}
}

type faultingEngine struct {
	engine.Engine
	mode string
}

type poisonGateEngine struct {
	engine.Engine
	lock    sync.Mutex
	calls   int
	entered chan struct{}
	release chan struct{}
}

func (e *poisonGateEngine) Submit(ctx context.Context, submissions []engine.Submission) ([]engine.Result, error) {
	e.lock.Lock()
	e.calls++
	call := e.calls
	e.lock.Unlock()
	if call == 1 {
		close(e.entered)
		select {
		case <-e.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	results, err := e.Engine.Submit(ctx, submissions)
	results = cloneFaultResults(results)
	if err == nil && call == 1 {
		results[0].Effect.Replayed = !results[0].Effect.Replayed
	}
	return results, err
}

type eofSignalingReader struct {
	reader *strings.Reader
	done   chan struct{}
	once   sync.Once
}

func newEOFSignalingReader(value string) *eofSignalingReader {
	return &eofSignalingReader{reader: strings.NewReader(value), done: make(chan struct{})}
}

func (r *eofSignalingReader) Read(buffer []byte) (int, error) {
	read, err := r.reader.Read(buffer)
	if err != nil {
		r.once.Do(func() { close(r.done) })
	}
	return read, err
}

func TestPoisonClosesAdmissionBeforeReleasingIngressWaiters(t *testing.T) {
	baseHandler, fenced := newHandlerFixture(t)
	_ = baseHandler
	poisoned := &poisonGateEngine{Engine: fenced, entered: make(chan struct{}), release: make(chan struct{})}
	handler, err := NewHandler(HandlerConfig{Engine: poisoned, Decoder: NewDecoder(0)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := handler.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown poison-gated handler: %v", err)
		}
	})

	first := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		first <- performRequest(handler, http.MethodPost, "/api/v1/commands", `[{"at":0,"kind":"tick"}]`, "application/json")
	}()
	<-poisoned.entered

	reader := newEOFSignalingReader(`[{"at":1,"kind":"tick"}]`)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/commands", reader)
	request.Header.Set("Content-Type", "application/json")
	second := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		second <- recorder
	}()
	<-reader.done
	close(poisoned.release)

	if response := <-first; response.Code != http.StatusInternalServerError {
		t.Fatalf("poisoning response = %d %s", response.Code, response.Body.String())
	}
	if response := <-second; response.Code != http.StatusServiceUnavailable {
		t.Fatalf("waiting response = %d %s", response.Code, response.Body.String())
	}
	poisoned.lock.Lock()
	calls := poisoned.calls
	poisoned.lock.Unlock()
	if calls != 1 {
		t.Fatalf("engine Submit calls = %d, want 1", calls)
	}
}

func (e *faultingEngine) Submit(ctx context.Context, submissions []engine.Submission) ([]engine.Result, error) {
	if e.mode == "transport" {
		return nil, errors.New("ambiguous transport failure")
	}
	results, err := e.Engine.Submit(ctx, submissions)
	results = cloneFaultResults(results)
	if err != nil {
		return results, err
	}
	switch e.mode {
	case "misaligned":
		return results[:len(results)-1], nil
	case "mismatch":
		results[0].Effect.Replayed = !results[0].Effect.Replayed
	}
	return results, nil
}

func cloneFaultResults(results []engine.Result) []engine.Result {
	cloned := slices.Clone(results)
	for index := range cloned {
		if cloned[index].Outcome != nil {
			outcome := *cloned[index].Outcome
			cloned[index].Outcome = &outcome
		}
		effect := cloned[index].Effect
		effect.Placed = slices.Clone(effect.Placed)
		for placement := range effect.Placed {
			effect.Placed[placement].Players = slices.Clone(effect.Placed[placement].Players)
		}
		effect.Reclaimed = slices.Clone(effect.Reclaimed)
		effect.Candidates = slices.Clone(effect.Candidates)
		for candidate := range effect.Candidates {
			if effect.Candidates[candidate].Rejected != nil {
				rejection := *effect.Candidates[candidate].Rejected
				effect.Candidates[candidate].Rejected = &rejection
			}
		}
		effect.Displaced = slices.Clone(effect.Displaced)
		effect.DrainOverdue = slices.Clone(effect.DrainOverdue)
		effect.Terminate = slices.Clone(effect.Terminate)
		cloned[index].Effect = effect
		if rejection, ok := cloned[index].Err.(*core.RejectionError); ok && rejection != nil {
			copy := *rejection
			cloned[index].Err = &copy
		}
	}
	return cloned
}

func TestCommandContractFailureIrreversiblyClosesAdmission(t *testing.T) {
	for _, mode := range []string{"transport", "misaligned", "mismatch"} {
		t.Run(mode, func(t *testing.T) {
			baseHandler, fenced := newHandlerFixture(t)
			_ = baseHandler
			handler, err := NewHandler(HandlerConfig{
				Engine: &faultingEngine{Engine: fenced, mode: mode}, Decoder: NewDecoder(0),
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := handler.Shutdown(context.Background()); err != nil {
					t.Errorf("shutdown faulting handler: %v", err)
				}
			})

			response := performRequest(handler, http.MethodPost, "/api/v1/commands", `[{"at":0,"kind":"tick"}]`, "application/json")
			if response.Code != http.StatusInternalServerError {
				t.Fatalf("fault response = %d %s", response.Code, response.Body.String())
			}
			closed := performRequest(handler, http.MethodGet, "/healthz", "", "")
			if closed.Code != http.StatusServiceUnavailable {
				t.Fatalf("admission after contract failure = %d %s", closed.Code, closed.Body.String())
			}
		})
	}
}

func TestCandidateDecisionComparatorKeys(t *testing.T) {
	rejection := &core.RejectionError{Reason: core.PodCordoned}
	tests := []struct {
		name     string
		previous core.Candidate
		current  core.Candidate
		want     string
	}{
		{name: "eligible", previous: core.Candidate{Rejected: rejection}, current: core.Candidate{}, want: "eligible"},
		{name: "remaining", previous: core.Candidate{Remaining: 1}, current: core.Candidate{Remaining: 2}, want: "remaining"},
		{name: "node fill", previous: core.Candidate{Remaining: 1, NodeFill: 2}, current: core.Candidate{Remaining: 1, NodeFill: 3}, want: "node_fill"},
		{name: "pod ID", previous: core.Candidate{Remaining: 1, NodeFill: 2, Pod: 3}, current: core.Candidate{Remaining: 1, NodeFill: 2, Pod: 4}, want: "pod_id"},
		{name: "equal", previous: core.Candidate{Remaining: 1, NodeFill: 2, Pod: 3}, current: core.Candidate{Remaining: 1, NodeFill: 2, Pod: 3}, want: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := candidateDecision(test.previous, test.current); got != test.want {
				t.Fatalf("candidateDecision() = %q, want %q", got, test.want)
			}
		})
	}
}

type signalingStreamWriter struct {
	header  http.Header
	flushed chan struct{}
	once    sync.Once
}

func newSignalingStreamWriter() *signalingStreamWriter {
	return &signalingStreamWriter{header: make(http.Header), flushed: make(chan struct{})}
}

func (w *signalingStreamWriter) Header() http.Header { return w.header }
func (*signalingStreamWriter) WriteHeader(int)       {}
func (*signalingStreamWriter) Write(data []byte) (int, error) {
	return len(data), nil
}
func (w *signalingStreamWriter) Flush() { w.once.Do(func() { close(w.flushed) }) }

func validFingerprint(value string) bool {
	if len(value) != 18 || !strings.HasPrefix(value, "0x") {
		return false
	}
	for _, character := range value[2:] {
		if character < '0' || character > '9' && character < 'a' || character > 'f' {
			return false
		}
	}
	return true
}
