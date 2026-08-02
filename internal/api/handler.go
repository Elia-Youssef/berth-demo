package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/Elia-Youssef/berth-demo/internal/core"
	"github.com/Elia-Youssef/berth-demo/internal/engine"
)

const (
	maxCommandBodyBytes = 1 << 20
	maxCommandInputs    = 4096
)

var ErrInvalidHandlerConfig = errors.New("invalid handler config")

// HandlerConfig supplies the command engine and its aligned ingress decoder.
type HandlerConfig struct {
	Engine            engine.Engine
	Decoder           *Decoder
	HistoryDivergence *HistoryDivergence
}

// Handler exposes the fixed HTTP surface and owns HTTP admission and SSE subscriptions.
type Handler struct {
	engine            engine.Engine
	decoder           *Decoder
	historyDivergence *HistoryDivergence
	ingress           sync.Mutex

	lock        sync.Mutex
	closing     bool
	active      int
	done        chan struct{}
	doneClosed  bool
	streamCtx   context.Context
	cancel      context.CancelFunc
	subscribers map[uint64]*stateSubscriber
	nextSub     uint64
}

type stateSubscriber struct {
	slot    chan *core.State
	version uint64
}

// NewHandler constructs the fixed API handler without taking ownership of its dependencies.
func NewHandler(config HandlerConfig) (*Handler, error) {
	if nilValue(config.Engine) || config.Decoder == nil {
		return nil, ErrInvalidHandlerConfig
	}
	divergence, err := validateHistoryDivergence(config.Engine, config.HistoryDivergence)
	if err != nil {
		return nil, err
	}
	streamCtx, cancel := context.WithCancel(context.Background())
	return &Handler{
		engine:            config.Engine,
		decoder:           config.Decoder,
		historyDivergence: divergence,
		done:              make(chan struct{}),
		streamCtx:         streamCtx,
		cancel:            cancel,
		subscribers:       make(map[uint64]*stateSubscriber),
	}, nil
}

func validateHistoryDivergence(running engine.Engine, divergence *HistoryDivergence) (*HistoryDivergence, error) {
	if divergence == nil {
		return nil, nil
	}
	if divergence.Issued <= uint32(divergence.Capacity) {
		return nil, ErrInvalidHandlerConfig
	}
	if _, found := running.SnapshotAt(divergence.Version); !found {
		return nil, ErrInvalidHandlerConfig
	}
	copy := *divergence
	return &copy, nil
}

func (h *Handler) makeStateEnvelope(state *core.State) (stateEnvelope, error) {
	if h == nil {
		return stateEnvelope{}, ErrInvalidHandlerConfig
	}
	return makeStateEnvelopeWithHistoryDivergence(state, h.historyDivergence)
}

func nilValue(value any) bool {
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

// ServeHTTP serves only the eight frozen route rows.
func (h *Handler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if h == nil || writer == nil || request == nil {
		return
	}
	if !h.enter() {
		writeProblem(writer, request, http.StatusServiceUnavailable, "handler-closed", "Service unavailable", "HTTP admission is closed")
		return
	}
	defer h.leave()

	path := request.URL.Path
	switch {
	case path == "/healthz":
		h.route(writer, request, http.MethodGet, h.handleHealth)
	case path == "/api/v1/commands":
		h.route(writer, request, http.MethodPost, h.handleCommands)
	case path == "/api/v1/state":
		h.route(writer, request, http.MethodGet, h.handleState)
	case path == "/api/v1/stream":
		h.route(writer, request, http.MethodGet, h.handleStream)
	case allocationSession(path) != "":
		h.route(writer, request, http.MethodGet, h.handleWaterfall)
	case path == "/api/v1/journal":
		h.route(writer, request, http.MethodGet, h.handleJournal)
	case path == "/api/v1/replay":
		h.route(writer, request, http.MethodPost, h.handleReplay)
	default:
		writeProblem(writer, request, http.StatusNotFound, "route-not-found", "Not found", "the requested route does not exist")
	}
}

func (h *Handler) route(writer http.ResponseWriter, request *http.Request, method string, next http.HandlerFunc) {
	if request.Method != method {
		writer.Header().Set("Allow", method)
		writeProblem(writer, request, http.StatusMethodNotAllowed, "method-not-allowed", "Method not allowed", "the route does not support this method")
		return
	}
	next(writer, request)
}

func allocationSession(path string) string {
	const prefix = "/api/v1/allocations/"
	if !strings.HasPrefix(path, prefix) {
		return ""
	}
	session := strings.TrimPrefix(path, prefix)
	if session == "" || strings.Contains(session, "/") {
		return ""
	}
	return session
}

// Shutdown closes admission, cancels streams, and waits for active handler work.
func (h *Handler) Shutdown(ctx context.Context) error {
	if h == nil || ctx == nil {
		return ErrInvalidHandlerConfig
	}
	done := h.closeAdmission()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *Handler) closeAdmission() <-chan struct{} {
	h.lock.Lock()
	if !h.closing {
		h.closing = true
		h.cancel()
		h.closeDoneIfIdleLocked()
	}
	done := h.done
	h.lock.Unlock()
	return done
}

func (h *Handler) enter() bool {
	h.lock.Lock()
	defer h.lock.Unlock()
	if h.closing {
		return false
	}
	h.active++
	return true
}

func (h *Handler) admissionOpen() bool {
	h.lock.Lock()
	defer h.lock.Unlock()
	return !h.closing
}

func (h *Handler) leave() {
	h.lock.Lock()
	h.active--
	h.closeDoneIfIdleLocked()
	h.lock.Unlock()
}

func (h *Handler) closeDoneIfIdleLocked() {
	if h.closing && h.active == 0 && !h.doneClosed {
		close(h.done)
		h.doneClosed = true
	}
}

func (h *Handler) handleHealth(writer http.ResponseWriter, request *http.Request) {
	if !requireNoQuery(writer, request) {
		return
	}
	writer.WriteHeader(http.StatusOK)
}

type commandResultGroupWire struct {
	Input       int                    `json:"input"`
	Submissions []submissionResultWire `json:"submissions"`
}

type commandResponseWire struct {
	Version     string                   `json:"version"`
	Fingerprint string                   `json:"fingerprint"`
	Results     []commandResultGroupWire `json:"results"`
}

func (h *Handler) handleCommands(writer http.ResponseWriter, request *http.Request) {
	if !requireNoQuery(writer, request) || !requireJSONMediaType(writer, request) {
		return
	}
	if h.historyDivergence != nil {
		writeEngineProblem(writer, request, engine.ErrClosed)
		return
	}
	inputs, err := decodeCommandBody(writer, request)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeProblem(writer, request, http.StatusRequestEntityTooLarge, "body-too-large", "Request body too large", err.Error())
			return
		}
		writeProblem(writer, request, http.StatusBadRequest, "invalid-command-body", "Invalid command body", err.Error())
		return
	}

	h.ingress.Lock()
	if !h.admissionOpen() {
		h.ingress.Unlock()
		writeProblem(writer, request, http.StatusServiceUnavailable, "handler-closed", "Service unavailable", "HTTP admission is closed")
		return
	}
	headBefore := h.engine.Snapshot()
	groups, projectedHead, err := h.decoder.DecodeBatch(inputs, headBefore)
	if err != nil {
		if errors.Is(err, ErrDecoderStateMismatch) || errors.Is(err, ErrProjectionMismatch) {
			h.closeAdmission()
			h.ingress.Unlock()
			writeProblem(writer, request, http.StatusInternalServerError, "ingress-state-mismatch", "Internal error", err.Error())
			return
		}
		h.ingress.Unlock()
		writeProblem(writer, request, http.StatusBadRequest, "command-decode-failed", "Command decode failed", err.Error())
		return
	}
	flatProjected, flat := flattenProjectedGroups(groups)
	if len(flat) > maxCommandInputs*2 {
		h.closeAdmission()
		h.ingress.Unlock()
		writeProblem(writer, request, http.StatusInternalServerError, "projection-failed", "Internal error", "decoded submission count exceeds the maximum expansion")
		return
	}
	beforeVersion := uint64(0)
	if headBefore != nil {
		beforeVersion = headBefore.Version()
	}
	results := []engine.Result{}
	if len(flat) != 0 {
		results, err = h.engine.Submit(h.streamCtx, flat)
		if err != nil {
			h.closeAdmission()
			h.ingress.Unlock()
			writeEngineProblem(writer, request, err)
			return
		}
		if len(results) != len(flat) {
			h.closeAdmission()
			h.ingress.Unlock()
			writeProblem(writer, request, http.StatusInternalServerError, "invalid-engine-result", "Internal error", "engine returned a misaligned result count")
			return
		}
	}
	head := h.engine.Snapshot()
	if err := h.validateProjection(flatProjected, results, projectedHead, head); err != nil {
		h.closeAdmission()
		h.ingress.Unlock()
		writeProblem(writer, request, http.StatusInternalServerError, "projection-disagreement", "Internal error", err.Error())
		return
	}
	response, err := commandResponse(head, groups, flatProjected, results)
	if err != nil {
		h.closeAdmission()
		h.ingress.Unlock()
		writeProblem(writer, request, http.StatusInternalServerError, "invalid-engine-result", "Internal error", err.Error())
		return
	}
	if head != nil && head.Version() != beforeVersion {
		h.publish(head)
	}
	h.ingress.Unlock()
	writeJSON(writer, http.StatusOK, response)
}

func decodeCommandBody(writer http.ResponseWriter, request *http.Request) ([]CommandInput, error) {
	body := http.MaxBytesReader(writer, request.Body, maxCommandBodyBytes)
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()
	var inputs []CommandInput
	if err := decoder.Decode(&inputs); err != nil {
		return nil, err
	}
	if inputs == nil {
		return nil, errors.New("request body must be a JSON array")
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, errors.New("request body contains multiple JSON values")
		}
		return nil, err
	}
	if len(inputs) > maxCommandInputs {
		return nil, fmt.Errorf("command array contains %d inputs; maximum is %d", len(inputs), maxCommandInputs)
	}
	return inputs, nil
}

func flattenProjectedGroups(groups [][]ProjectedSubmission) ([]ProjectedSubmission, []engine.Submission) {
	total := 0
	for _, group := range groups {
		total += len(group)
	}
	projected := make([]ProjectedSubmission, 0, total)
	submissions := make([]engine.Submission, 0, total)
	for _, group := range groups {
		for _, entry := range group {
			projected = append(projected, entry)
			submissions = append(submissions, entry.Submission)
		}
	}
	return projected, submissions
}

func commandResponse(head *core.State, groups [][]ProjectedSubmission, flat []ProjectedSubmission, results []engine.Result) (commandResponseWire, error) {
	state, err := makeStateEnvelope(head)
	if err != nil {
		return commandResponseWire{}, err
	}
	response := commandResponseWire{Version: state.Version, Fingerprint: state.Fingerprint, Results: []commandResultGroupWire{}}
	offset := 0
	for input, group := range groups {
		wireGroup := commandResultGroupWire{Input: input, Submissions: []submissionResultWire{}}
		for range group {
			projected := flat[offset]
			result := results[offset]
			wire, err := makeSubmissionResult(projected.Submission, result, projected.Version)
			if err != nil {
				return commandResponseWire{}, err
			}
			wireGroup.Submissions = append(wireGroup.Submissions, wire)
			offset++
		}
		response.Results = append(response.Results, wireGroup)
	}
	return response, nil
}

func (h *Handler) validateProjection(projected []ProjectedSubmission, actual []engine.Result, projectedHead, head *core.State) error {
	if len(projected) != len(actual) {
		return fmt.Errorf("%w: result count", ErrProjectionMismatch)
	}
	if projectedHead == nil || head == nil || projectedHead.Version() != head.Version() || projectedHead.Fingerprint() != head.Fingerprint() {
		return fmt.Errorf("%w: published head", ErrProjectionMismatch)
	}
	for index := range actual {
		entry := projected[index]
		if !projectionsEqual(entry.Result, actual[index]) {
			return fmt.Errorf("%w at sequence %d: result", ErrProjectionMismatch, entry.Submission.Seq)
		}
		records := h.engine.Records(entry.Submission.Seq, entry.Submission.Seq)
		if len(records) != 1 || !reflect.DeepEqual(records[0].Submission, entry.Submission) || records[0].Version != entry.Version ||
			!projectionsEqual(entry.Result, records[0].Result) {
			return fmt.Errorf("%w at sequence %d: record", ErrProjectionMismatch, entry.Submission.Seq)
		}
	}
	return nil
}

func (h *Handler) handleState(writer http.ResponseWriter, request *http.Request) {
	query, ok := strictQuery(writer, request, "at")
	if !ok {
		return
	}
	state := h.engine.Snapshot()
	if values, present := query["at"]; present {
		version, valid := parseSingleUint64(values)
		if !valid {
			writeProblem(writer, request, http.StatusBadRequest, "invalid-query", "Invalid query", "at must be one non-empty base-10 uint64")
			return
		}
		var found bool
		state, found = h.engine.SnapshotAt(version)
		if !found {
			writeProblem(writer, request, http.StatusNotFound, "state-not-found", "State not found", "the requested accepted version is not retained")
			return
		}
	}
	envelope, err := h.makeStateEnvelope(state)
	if err != nil {
		writeProblem(writer, request, http.StatusInternalServerError, "invalid-state", "Internal error", err.Error())
		return
	}
	writeJSON(writer, http.StatusOK, envelope)
}

func (h *Handler) handleStream(writer http.ResponseWriter, request *http.Request) {
	if !requireNoQuery(writer, request) {
		return
	}
	flusher, ok := writer.(http.Flusher)
	if !ok {
		writeProblem(writer, request, http.StatusInternalServerError, "stream-unsupported", "Streaming unavailable", "the response writer does not support flushing")
		return
	}
	id, slot, ok := h.subscribe()
	if !ok {
		writeProblem(writer, request, http.StatusInternalServerError, "invalid-state", "Internal error", "engine returned a nil state")
		return
	}
	defer h.unsubscribe(id)
	writer.Header().Set("Content-Type", "text/event-stream")
	writer.Header().Set("Cache-Control", "no-cache")
	writer.WriteHeader(http.StatusOK)
	flusher.Flush()
	for {
		select {
		case <-h.streamCtx.Done():
			return
		case <-request.Context().Done():
			return
		case snapshot := <-slot:
			envelope, err := h.makeStateEnvelope(snapshot)
			if err != nil {
				return
			}
			encoded, err := json.Marshal(envelope)
			if err != nil {
				return
			}
			if _, err := fmt.Fprintf(writer, "id: %s\nevent: state\ndata: %s\n\n", envelope.Version, encoded); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (h *Handler) subscribe() (uint64, <-chan *core.State, bool) {
	h.lock.Lock()
	defer h.lock.Unlock()
	initial := h.engine.Snapshot()
	if initial == nil {
		return 0, nil, false
	}
	id := h.nextSub
	h.nextSub++
	slot := make(chan *core.State, 1)
	slot <- initial
	h.subscribers[id] = &stateSubscriber{slot: slot, version: initial.Version()}
	return id, slot, true
}

func (h *Handler) unsubscribe(id uint64) {
	h.lock.Lock()
	delete(h.subscribers, id)
	h.lock.Unlock()
}

func (h *Handler) publish(state *core.State) {
	if state == nil {
		return
	}
	h.lock.Lock()
	defer h.lock.Unlock()
	for _, subscriber := range h.subscribers {
		if subscriber.version == state.Version() {
			continue
		}
		select {
		case <-subscriber.slot:
		default:
		}
		select {
		case subscriber.slot <- state:
			subscriber.version = state.Version()
		default:
		}
	}
}

type waterfallCandidateWire struct {
	Pod       uint32         `json:"pod"`
	Remaining uint16         `json:"remaining"`
	NodeFill  uint32         `json:"node_fill"`
	Rejection *rejectionWire `json:"rejection"`
	DecidedBy string         `json:"decided_by"`
}

type waterfallEnvelope struct {
	Version     string                   `json:"version"`
	Fingerprint string                   `json:"fingerprint"`
	Sequence    string                   `json:"sequence"`
	Session     string                   `json:"session"`
	Candidates  []waterfallCandidateWire `json:"candidates"`
}

func (h *Handler) handleWaterfall(writer http.ResponseWriter, request *http.Request) {
	if !requireNoQuery(writer, request) {
		return
	}
	session := allocationSession(request.URL.Path)
	var selected *engine.Record
	for _, record := range h.engine.Records(0, math.MaxUint64) {
		command, ok := record.Submission.Cmd.(core.Allocate)
		if !ok || command.SessionName != session || len(record.Result.Effect.Candidates) == 0 {
			continue
		}
		copy := record
		selected = &copy
	}
	if selected == nil {
		writeProblem(writer, request, http.StatusNotFound, "allocation-not-found", "Allocation not found", "no retained allocation waterfall exists for this session")
		return
	}
	state, found := h.engine.SnapshotAt(selected.Version)
	if !found {
		writeProblem(writer, request, http.StatusInternalServerError, "state-not-retained", "Internal error", "the waterfall snapshot is not retained")
		return
	}
	stateWire, err := makeStateEnvelope(state)
	if err != nil {
		writeProblem(writer, request, http.StatusInternalServerError, "invalid-state", "Internal error", err.Error())
		return
	}
	envelope := waterfallEnvelope{
		Version: stateWire.Version, Fingerprint: stateWire.Fingerprint,
		Sequence: formatUint64(selected.Submission.Seq), Session: session, Candidates: []waterfallCandidateWire{},
	}
	for index, candidate := range selected.Result.Effect.Candidates {
		decidedBy := ""
		if index > 0 {
			decidedBy = candidateDecision(selected.Result.Effect.Candidates[index-1], candidate)
		}
		envelope.Candidates = append(envelope.Candidates, waterfallCandidateWire{
			Pod: uint32(candidate.Pod), Remaining: candidate.Remaining, NodeFill: candidate.NodeFill,
			Rejection: makeRejection(candidate.Rejected), DecidedBy: decidedBy,
		})
	}
	writeJSON(writer, http.StatusOK, envelope)
}

func candidateDecision(previous, current core.Candidate) string {
	if (previous.Rejected == nil) != (current.Rejected == nil) {
		return "eligible"
	}
	if previous.Remaining != current.Remaining {
		return "remaining"
	}
	if previous.NodeFill != current.NodeFill {
		return "node_fill"
	}
	if previous.Pod != current.Pod {
		return "pod_id"
	}
	return ""
}

type metadataWire struct {
	Beat string `json:"beat"`
	Note string `json:"note"`
}

type submissionWire struct {
	Sequence string      `json:"sequence"`
	Command  commandWire `json:"command"`
}

type journalRecordWire struct {
	Submission submissionWire       `json:"submission"`
	Metadata   metadataWire         `json:"metadata"`
	Result     submissionResultWire `json:"result"`
	Journaled  bool                 `json:"journaled"`
}

type journalEnvelope struct {
	Version     string              `json:"version"`
	Fingerprint string              `json:"fingerprint"`
	Records     []journalRecordWire `json:"records"`
}

func (h *Handler) handleJournal(writer http.ResponseWriter, request *http.Request) {
	query, ok := strictQuery(writer, request, "from", "to")
	if !ok {
		return
	}
	from, to := uint64(0), uint64(math.MaxUint64)
	if values, present := query["from"]; present {
		var valid bool
		from, valid = parseSingleUint64(values)
		if !valid {
			writeProblem(writer, request, http.StatusBadRequest, "invalid-query", "Invalid query", "from must be one non-empty base-10 uint64")
			return
		}
	}
	if values, present := query["to"]; present {
		var valid bool
		to, valid = parseSingleUint64(values)
		if !valid {
			writeProblem(writer, request, http.StatusBadRequest, "invalid-query", "Invalid query", "to must be one non-empty base-10 uint64")
			return
		}
	}
	if from > to {
		writeProblem(writer, request, http.StatusBadRequest, "invalid-query", "Invalid query", "from must not exceed to")
		return
	}
	h.ingress.Lock()
	snapshot := h.engine.Snapshot()
	records := h.engine.Records(from, to)
	h.ingress.Unlock()
	head, err := makeStateEnvelope(snapshot)
	if err != nil {
		writeProblem(writer, request, http.StatusInternalServerError, "invalid-state", "Internal error", err.Error())
		return
	}
	envelope := journalEnvelope{Version: head.Version, Fingerprint: head.Fingerprint, Records: []journalRecordWire{}}
	for _, record := range records {
		command, err := makeCommand(record.Submission.Cmd)
		if err != nil {
			writeProblem(writer, request, http.StatusInternalServerError, "invalid-record", "Internal error", err.Error())
			return
		}
		result, err := makeSubmissionResult(record.Submission, record.Result, record.Version)
		if err != nil {
			writeProblem(writer, request, http.StatusInternalServerError, "invalid-record", "Internal error", err.Error())
			return
		}
		envelope.Records = append(envelope.Records, journalRecordWire{
			Submission: submissionWire{
				Sequence: formatUint64(record.Submission.Seq), Command: command,
			},
			Metadata: metadataWire{Beat: record.Submission.Meta.Beat, Note: record.Submission.Meta.Note},
			Result:   result, Journaled: record.Result.Outcome != nil,
		})
	}
	writeJSON(writer, http.StatusOK, envelope)
}

type replayDivergenceWire struct {
	Sequence string `json:"sequence"`
	Detail   string `json:"detail"`
}

type replayEnvelope struct {
	Version           string                `json:"version"`
	Fingerprint       string                `json:"fingerprint"`
	ReplayVersion     string                `json:"replay_version"`
	ReplayFingerprint string                `json:"replay_fingerprint"`
	Records           int                   `json:"records"`
	Matches           bool                  `json:"matches"`
	Divergence        *replayDivergenceWire `json:"divergence"`
}

func (h *Handler) handleReplay(writer http.ResponseWriter, request *http.Request) {
	if !requireNoQuery(writer, request) {
		return
	}
	body, err := io.ReadAll(io.LimitReader(request.Body, 1))
	if err != nil || len(body) != 0 {
		detail := "replay requires an empty request body"
		if err != nil {
			detail = err.Error()
		}
		writeProblem(writer, request, http.StatusBadRequest, "invalid-replay-body", "Invalid replay body", detail)
		return
	}
	h.ingress.Lock()
	head := h.engine.Snapshot()
	records := h.engine.Records(0, math.MaxUint64)
	h.ingress.Unlock()
	if head == nil {
		writeProblem(writer, request, http.StatusInternalServerError, "invalid-state", "Internal error", "engine returned a nil state")
		return
	}
	replayed := &core.State{}
	journaled := make([]engine.Record, 0)
	for _, record := range records {
		if record.Result.Outcome != nil {
			journaled = append(journaled, record)
		}
	}
	var divergence *replayDivergenceWire
	var lastSequence uint64
	for _, record := range journaled {
		lastSequence = record.Submission.Seq
		next, outcome, _, applyErr := replayed.Apply(record.Submission.Cmd)
		if applyErr != nil {
			divergence = &replayDivergenceWire{Sequence: formatUint64(record.Submission.Seq), Detail: applyErr.Error()}
			break
		}
		if outcome != *record.Result.Outcome {
			divergence = &replayDivergenceWire{Sequence: formatUint64(record.Submission.Seq), Detail: "recomputed outcome does not match the recorded outcome"}
			break
		}
		replayed = next
	}
	matches := divergence == nil && replayed.Version() == head.Version() && replayed.Fingerprint() == head.Fingerprint()
	if !matches && divergence == nil {
		divergence = &replayDivergenceWire{Sequence: formatUint64(lastSequence), Detail: "replayed head does not match the published head"}
	}
	envelope := replayEnvelope{
		Version: formatUint64(head.Version()), Fingerprint: formatFingerprint(head.Fingerprint()),
		ReplayVersion: formatUint64(replayed.Version()), ReplayFingerprint: formatFingerprint(replayed.Fingerprint()),
		Records: len(journaled), Matches: matches, Divergence: divergence,
	}
	writeJSON(writer, http.StatusOK, envelope)
}

type problemWire struct {
	Type     string `json:"type"`
	Title    string `json:"title"`
	Status   int    `json:"status"`
	Detail   string `json:"detail"`
	Instance string `json:"instance"`
	Code     string `json:"code"`
}

func writeProblem(writer http.ResponseWriter, request *http.Request, status int, code, title, detail string) {
	instance := ""
	if request != nil && request.URL != nil {
		instance = request.URL.RequestURI()
	}
	writer.Header().Set("Content-Type", "application/problem+json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(problemWire{
		Type: "urn:berth:problem:" + code, Title: title, Status: status, Detail: detail, Instance: instance, Code: code,
	})
}

func writeEngineProblem(writer http.ResponseWriter, request *http.Request, err error) {
	status, code, title := http.StatusInternalServerError, "engine-failure", "Internal error"
	switch {
	case errors.Is(err, engine.ErrSequenceBehind), errors.Is(err, engine.ErrSequenceDuplicate),
		errors.Is(err, engine.ErrSequenceConflict), errors.Is(err, engine.ErrReorderWindow), errors.Is(err, engine.ErrSequenceExhausted):
		status, code, title = http.StatusConflict, "sequence-conflict", "Sequence conflict"
	case errors.Is(err, engine.ErrClosed), errors.Is(err, engine.ErrInvalidSubmission), errors.Is(err, engine.ErrJournal), errors.Is(err, engine.ErrSequenceGap),
		errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		status, code, title = http.StatusServiceUnavailable, "engine-unavailable", "Service unavailable"
	}
	writeProblem(writer, request, status, code, title, err.Error())
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}

func requireJSONMediaType(writer http.ResponseWriter, request *http.Request) bool {
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeProblem(writer, request, http.StatusUnsupportedMediaType, "unsupported-media-type", "Unsupported media type", "Content-Type must be application/json")
		return false
	}
	return true
}

func requireNoQuery(writer http.ResponseWriter, request *http.Request) bool {
	query, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil || len(query) != 0 {
		detail := "this route does not accept query parameters"
		if err != nil {
			detail = "malformed query string"
		}
		writeProblem(writer, request, http.StatusBadRequest, "invalid-query", "Invalid query", detail)
		return false
	}
	return true
}

func strictQuery(writer http.ResponseWriter, request *http.Request, allowed ...string) (url.Values, bool) {
	query, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil {
		writeProblem(writer, request, http.StatusBadRequest, "invalid-query", "Invalid query", "malformed query string")
		return nil, false
	}
	keys := make([]string, 0, len(query))
	for key := range query {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		if !slices.Contains(allowed, key) {
			writeProblem(writer, request, http.StatusBadRequest, "invalid-query", "Invalid query", "unsupported query parameter: "+key)
			return nil, false
		}
	}
	return query, true
}

func parseSingleUint64(values []string) (uint64, bool) {
	if len(values) != 1 || values[0] == "" || strings.HasPrefix(values[0], "+") || strings.HasPrefix(values[0], "-") {
		return 0, false
	}
	value, err := strconv.ParseUint(values[0], 10, 64)
	return value, err == nil
}

var _ http.Handler = (*Handler)(nil)
