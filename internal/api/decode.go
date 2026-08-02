package api

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"
	"sync"

	"github.com/Elia-Youssef/berth-demo/internal/core"
	"github.com/Elia-Youssef/berth-demo/internal/engine"
)

// MaxJSONLLineBytes bounds memory used to decode one physical JSONL line.
const MaxJSONLLineBytes = 1 << 20

var (
	// ErrUnknownKind reports an unsupported command kind.
	ErrUnknownKind = errors.New("unknown command kind")
	// ErrInvalidKey reports an idempotency key that is not exactly 32 lowercase hex characters.
	ErrInvalidKey = errors.New("invalid idempotency key")
	// ErrTimeRegression reports a command instant earlier than the decoder's logical instant.
	ErrTimeRegression = errors.New("logical time regression")
	// ErrMissingField reports a missing name required to identify a command target.
	ErrMissingField = errors.New("missing required field")
	// ErrSequenceOverflow reports that no additional ingress sequence can be represented.
	ErrSequenceOverflow = errors.New("submission sequence overflow")
	// ErrIDOverflow reports that a first-appearance registry exhausted uint32 identifiers.
	ErrIDOverflow = errors.New("identifier registry overflow")
	// ErrInvalidRecoveredState reports that durable names cannot seed a decoder safely.
	ErrInvalidRecoveredState = errors.New("invalid recovered state")
	// ErrDecoderStateMismatch reports a decoder and engine head that do not describe the same ingress state.
	ErrDecoderStateMismatch = errors.New("decoder state does not match engine head")
	// ErrProjectionMismatch reports an impossible disagreement while privately projecting decoded work.
	ErrProjectionMismatch = errors.New("command projection mismatch")
)

// CommandInput is the shared wire representation used by JSONL and later HTTP command decoding.
type CommandInput struct {
	At       core.Instant `json:"at"`
	Kind     string       `json:"kind"`
	Key      string       `json:"key,omitempty"`
	Pod      string       `json:"pod,omitempty"`
	Fleet    string       `json:"fleet,omitempty"`
	Session  string       `json:"session,omitempty"`
	Player   string       `json:"player,omitempty"`
	Players  []string     `json:"players,omitempty"`
	Seats    uint16       `json:"seats,omitempty"`
	Capacity uint16       `json:"capacity,omitempty"`
	Node     uint32       `json:"node,omitempty"`
	Epoch    uint32       `json:"epoch,omitempty"`
	Deadline core.Instant `json:"deadline,omitempty"`
	Beat     string       `json:"beat,omitempty"`
	Note     string       `json:"note,omitempty"`
}

// JSONLInput retains one strict command input and its one-based physical line.
type JSONLInput struct {
	Line  int
	Input CommandInput
}

// ProjectedSubmission binds one decoded submission to its expected domain result and published version.
type ProjectedSubmission struct {
	Submission engine.Submission
	Result     engine.Result
	Version    uint64
}

// DecodeError identifies the one-based physical JSONL line that failed.
type DecodeError struct {
	Line int
	Err  error
}

// Error implements error.
func (e *DecodeError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("line %d: %v", e.Line, e.Err)
}

// Unwrap exposes the underlying syntax, shape, key, time, or registry error.
func (e *DecodeError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Decoder owns deterministic first-appearance registries, logical time, and ingress sequencing.
type Decoder struct {
	lock              sync.Mutex
	pods              map[string]core.PodID
	fleets            map[string]core.FleetID
	sessions          map[string]core.SessionID
	players           map[string]core.PlayerID
	now               core.Instant
	nextSequence      uint64
	sequenceExhausted bool
	associated        bool
	headVersion       uint64
	headFingerprint   uint64
}

// NewDecoder returns an empty decoder whose first emitted submission uses firstSequence.
func NewDecoder(firstSequence uint64) *Decoder {
	empty := &core.State{}
	return &Decoder{
		pods:            make(map[string]core.PodID),
		fleets:          make(map[string]core.FleetID),
		sessions:        make(map[string]core.SessionID),
		players:         make(map[string]core.PlayerID),
		nextSequence:    firstSequence,
		associated:      true,
		headVersion:     empty.Version(),
		headFingerprint: empty.Fingerprint(),
	}
}

// NewDecoderFromState restores durable first-appearance registries and logical time from state.
func NewDecoderFromState(firstSequence uint64, state *core.State) (*Decoder, error) {
	if state == nil {
		return nil, fmt.Errorf("%w: nil state", ErrInvalidRecoveredState)
	}
	decoder := NewDecoder(firstSequence)
	decoder.now = state.Now()
	decoder.headVersion = state.Version()
	decoder.headFingerprint = state.Fingerprint()

	fleets := state.Fleets()
	for index, fleet := range fleets {
		if uint64(uint32(fleet.ID)) != uint64(index) || fleet.Name == "" {
			return nil, fmt.Errorf("%w: fleet %d", ErrInvalidRecoveredState, index)
		}
		if err := restoreName(decoder.fleets, fleet.Name, fleet.ID); err != nil {
			return nil, fmt.Errorf("%w: fleet %d: %v", ErrInvalidRecoveredState, index, err)
		}
	}

	pods := state.Pods()
	for index, pod := range pods {
		if uint64(uint32(pod.ID)) != uint64(index) {
			return nil, fmt.Errorf("%w: pod %d", ErrInvalidRecoveredState, index)
		}
		name, ok := state.PodName(pod.ID)
		if !ok || name == "" {
			return nil, fmt.Errorf("%w: pod %d has no name", ErrInvalidRecoveredState, index)
		}
		if err := restoreName(decoder.pods, name, pod.ID); err != nil {
			return nil, fmt.Errorf("%w: pod %d: %v", ErrInvalidRecoveredState, index, err)
		}
	}

	if err := restoreDenseNames(state.SessionName, decoder.sessions); err != nil {
		return nil, fmt.Errorf("%w: sessions: %v", ErrInvalidRecoveredState, err)
	}
	if err := restoreDenseNames(state.PlayerName, decoder.players); err != nil {
		return nil, fmt.Errorf("%w: players: %v", ErrInvalidRecoveredState, err)
	}
	return decoder, nil
}

func restoreDenseNames[T ~uint32](lookup func(T) (string, bool), registry map[string]T) error {
	for raw := uint64(0); ; raw++ {
		if raw > uint64(^uint32(0)) {
			return ErrIDOverflow
		}
		id := T(uint32(raw))
		name, ok := lookup(id)
		if !ok {
			return nil
		}
		if name == "" {
			return fmt.Errorf("empty name at ID %d", raw)
		}
		if err := restoreName(registry, name, id); err != nil {
			return err
		}
	}
}

func restoreName[T ~uint32](registry map[string]T, name string, id T) error {
	if uint64(uint32(id)) != uint64(len(registry)) {
		return fmt.Errorf("non-dense ID %d", uint32(id))
	}
	if prior, exists := registry[name]; exists {
		return fmt.Errorf("duplicate name %q at IDs %d and %d", name, uint32(prior), uint32(id))
	}
	registry[name] = id
	return nil
}

// Decode converts one command input and any required synthesized Tick into ordered submissions.
func (d *Decoder) Decode(input CommandInput) ([]engine.Submission, error) {
	if d == nil {
		return nil, errors.New("nil decoder")
	}
	d.lock.Lock()
	defer d.lock.Unlock()
	decoded, err := d.decode(input)
	if err == nil {
		d.associated = false
	}
	return decoded, err
}

// DecodeBatch transactionally decodes and privately projects one ordered HTTP command array.
func (d *Decoder) DecodeBatch(inputs []CommandInput, state *core.State) ([][]ProjectedSubmission, *core.State, error) {
	if d == nil {
		return nil, nil, errors.New("nil decoder")
	}
	if state == nil {
		return nil, nil, fmt.Errorf("%w: nil engine head", ErrDecoderStateMismatch)
	}
	d.lock.Lock()
	defer d.lock.Unlock()

	decoderState := d.snapshot()
	if err := decoderState.matches(state); err != nil {
		return nil, nil, err
	}
	projected := state
	groups := make([][]ProjectedSubmission, len(inputs))
	for index, input := range inputs {
		priorPods := maps.Clone(decoderState.pods)
		priorFleets := maps.Clone(decoderState.fleets)
		priorSessions := maps.Clone(decoderState.sessions)
		priorPlayers := maps.Clone(decoderState.players)
		decoded, err := decoderState.decode(input)
		if err != nil {
			return nil, nil, fmt.Errorf("input %d: %w", index, err)
		}
		if len(decoded) == 0 {
			return nil, nil, fmt.Errorf("%w: input %d emitted no submission", ErrProjectionMismatch, index)
		}
		group := make([]ProjectedSubmission, 0, len(decoded))
		var explicitRejected bool
		for submissionIndex, submission := range decoded {
			next, outcome, effect, applyErr := projected.Apply(submission.Cmd)
			result := engine.Result{Effect: effect, Err: applyErr}
			explicit := submissionIndex == len(decoded)-1
			if applyErr != nil {
				var rejection *core.RejectionError
				if !errors.As(applyErr, &rejection) || !explicit {
					return nil, nil, fmt.Errorf("%w at input %d sequence %d: %v", ErrProjectionMismatch, index, submission.Seq, applyErr)
				}
				explicitRejected = true
			} else {
				accepted := outcome
				result.Outcome = &accepted
				projected = next
			}
			group = append(group, ProjectedSubmission{
				Submission: submission,
				Result:     result,
				Version:    projected.Version(),
			})
		}
		if explicitRejected {
			decoderState.pods = priorPods
			decoderState.fleets = priorFleets
			decoderState.sessions = priorSessions
			decoderState.players = priorPlayers
		}
		groups[index] = slices.Clip(group)
	}
	decoderState.associated = true
	decoderState.headVersion = projected.Version()
	decoderState.headFingerprint = projected.Fingerprint()
	d.commit(decoderState)
	return slices.Clip(groups), projected, nil
}

// DecodeJSONLInputs strict-parses design inputs without mutating a Decoder.
func DecodeJSONLInputs(reader io.Reader) ([]JSONLInput, error) {
	if reader == nil {
		return nil, errors.New("nil JSONL reader")
	}

	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64*1024), MaxJSONLLineBytes+1)
	lineNumber := 0
	inputs := make([]JSONLInput, 0)
	for scanner.Scan() {
		lineNumber++
		line := scanner.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		if len(line) > MaxJSONLLineBytes {
			return nil, &DecodeError{Line: lineNumber, Err: fmt.Errorf("JSONL line exceeds %d bytes", MaxJSONLLineBytes)}
		}
		input, err := decodeStrictInput(line)
		if err != nil {
			return nil, &DecodeError{Line: lineNumber, Err: err}
		}
		inputs = append(inputs, JSONLInput{Line: lineNumber, Input: input})
	}
	if err := scanner.Err(); err != nil {
		return nil, &DecodeError{Line: lineNumber + 1, Err: err}
	}
	return slices.Clip(inputs), nil
}

// DecodeJSONL decodes strict JSON objects while preserving one-based physical line diagnostics.
func (d *Decoder) DecodeJSONL(reader io.Reader) ([]engine.Submission, error) {
	if d == nil {
		return nil, errors.New("nil decoder")
	}
	inputs, err := DecodeJSONLInputs(reader)
	if err != nil {
		return nil, err
	}

	d.lock.Lock()
	defer d.lock.Unlock()

	state := d.snapshot()
	submissions := make([]engine.Submission, 0)
	for _, source := range inputs {
		decoded, decodeErr := state.decode(source.Input)
		if decodeErr != nil {
			return nil, &DecodeError{Line: source.Line, Err: decodeErr}
		}
		submissions = append(submissions, decoded...)
	}
	d.commit(state)
	d.associated = false
	return slices.Clip(submissions), nil
}

type decoderState struct {
	pods              map[string]core.PodID
	fleets            map[string]core.FleetID
	sessions          map[string]core.SessionID
	players           map[string]core.PlayerID
	now               core.Instant
	nextSequence      uint64
	sequenceExhausted bool
	associated        bool
	headVersion       uint64
	headFingerprint   uint64
}

func (d *Decoder) decode(input CommandInput) ([]engine.Submission, error) {
	state := d.snapshot()
	submissions, err := state.decode(input)
	if err != nil {
		return nil, err
	}
	d.commit(state)
	return submissions, nil
}

func (d *Decoder) snapshot() decoderState {
	state := decoderState{
		pods:              maps.Clone(d.pods),
		fleets:            maps.Clone(d.fleets),
		sessions:          maps.Clone(d.sessions),
		players:           maps.Clone(d.players),
		now:               d.now,
		nextSequence:      d.nextSequence,
		sequenceExhausted: d.sequenceExhausted,
		associated:        d.associated,
		headVersion:       d.headVersion,
		headFingerprint:   d.headFingerprint,
	}
	state.ensureRegistries()
	return state
}

func (d *Decoder) commit(state decoderState) {
	d.pods = state.pods
	d.fleets = state.fleets
	d.sessions = state.sessions
	d.players = state.players
	d.now = state.now
	d.nextSequence = state.nextSequence
	d.sequenceExhausted = state.sequenceExhausted
	d.associated = state.associated
	d.headVersion = state.headVersion
	d.headFingerprint = state.headFingerprint
}

func (s decoderState) matches(state *core.State) error {
	if !s.associated || s.now != state.Now() || s.headVersion != state.Version() || s.headFingerprint != state.Fingerprint() {
		return ErrDecoderStateMismatch
	}
	restored, err := NewDecoderFromState(s.nextSequence, state)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrDecoderStateMismatch, err)
	}
	if !maps.Equal(s.pods, restored.pods) || !maps.Equal(s.fleets, restored.fleets) ||
		!maps.Equal(s.sessions, restored.sessions) || !maps.Equal(s.players, restored.players) {
		return ErrDecoderStateMismatch
	}
	return nil
}

func projectionsEqual(expected, actual engine.Result) bool {
	if (expected.Outcome == nil) != (actual.Outcome == nil) || !reflect.DeepEqual(expected.Effect, actual.Effect) {
		return false
	}
	if expected.Outcome != nil && *expected.Outcome != *actual.Outcome {
		return false
	}
	var expectedRejection, actualRejection *core.RejectionError
	expectedIsRejection := errors.As(expected.Err, &expectedRejection)
	actualIsRejection := errors.As(actual.Err, &actualRejection)
	if expectedIsRejection != actualIsRejection {
		return false
	}
	if expectedIsRejection && *expectedRejection != *actualRejection {
		return false
	}
	if expected.Err == nil || actual.Err == nil {
		return expected.Err == nil && actual.Err == nil
	}
	return expectedIsRejection && actualIsRejection
}

func (s *decoderState) decode(input CommandInput) ([]engine.Submission, error) {
	command, err := s.command(input)
	if err != nil {
		return nil, err
	}
	if input.At < s.now {
		return nil, fmt.Errorf("%w: %d before %d", ErrTimeRegression, input.At, s.now)
	}

	submissions := make([]engine.Submission, 0, 2)
	if input.Kind != core.KindTick.String() && input.At > s.now {
		synthesized, err := s.submission(core.Tick{Now: input.At}, engine.Metadata{})
		if err != nil {
			return nil, err
		}
		submissions = append(submissions, synthesized)
		s.now = input.At
	}
	metadata := engine.Metadata{Beat: input.Beat, Note: input.Note}
	submission, err := s.submission(command, metadata)
	if err != nil {
		return nil, err
	}
	submissions = append(submissions, submission)
	if input.Kind == core.KindTick.String() {
		s.now = input.At
	}
	return slices.Clip(submissions), nil
}

func (s *decoderState) ensureRegistries() {
	if s.pods == nil {
		s.pods = make(map[string]core.PodID)
	}
	if s.fleets == nil {
		s.fleets = make(map[string]core.FleetID)
	}
	if s.sessions == nil {
		s.sessions = make(map[string]core.SessionID)
	}
	if s.players == nil {
		s.players = make(map[string]core.PlayerID)
	}
}

func (s *decoderState) command(input CommandInput) (core.Command, error) {
	switch input.Kind {
	case "allocate":
		if err := requireNames("session", input.Session, "fleet", input.Fleet); err != nil {
			return nil, err
		}
		key, err := parseKey(input.Key)
		if err != nil {
			return nil, err
		}
		session, err := intern(input.Session, s.sessions)
		if err != nil {
			return nil, err
		}
		fleet, err := intern(input.Fleet, s.fleets)
		if err != nil {
			return nil, err
		}
		players := make([]core.PlayerID, len(input.Players))
		for index, name := range input.Players {
			if name == "" {
				return nil, fmt.Errorf("%w: players[%d]", ErrMissingField, index)
			}
			player, err := intern(name, s.players)
			if err != nil {
				return nil, err
			}
			players[index] = player
		}
		return core.Allocate{
			Key:         key,
			Session:     session,
			SessionName: input.Session,
			Fleet:       fleet,
			Seats:       input.Seats,
			Players:     players,
			PlayerNames: slices.Clone(input.Players),
			Deadline:    input.Deadline,
		}, nil
	case "confirm":
		session, err := requiredIntern("session", input.Session, s.sessions)
		return core.Confirm{Session: session}, err
	case "release":
		session, err := requiredIntern("session", input.Session, s.sessions)
		return core.Release{Session: session}, err
	case "disconnect":
		if err := requireNames("session", input.Session, "player", input.Player); err != nil {
			return nil, err
		}
		session, err := intern(input.Session, s.sessions)
		if err != nil {
			return nil, err
		}
		player, err := intern(input.Player, s.players)
		return core.Disconnect{Session: session, Player: player, Deadline: input.Deadline}, err
	case "reconnect":
		if err := requireNames("session", input.Session, "player", input.Player); err != nil {
			return nil, err
		}
		session, err := intern(input.Session, s.sessions)
		if err != nil {
			return nil, err
		}
		player, err := intern(input.Player, s.players)
		return core.Reconnect{Session: session, Player: player}, err
	case "heartbeat":
		pod, err := requiredIntern("pod", input.Pod, s.pods)
		return core.Heartbeat{Pod: pod, Epoch: core.LeaseEpoch(input.Epoch), Deadline: input.Deadline}, err
	case "cordon":
		pod, err := requiredIntern("pod", input.Pod, s.pods)
		return core.Cordon{Pod: pod}, err
	case "uncordon":
		pod, err := requiredIntern("pod", input.Pod, s.pods)
		return core.Uncordon{Pod: pod}, err
	case "drain":
		pod, err := requiredIntern("pod", input.Pod, s.pods)
		return core.Drain{Pod: pod, Deadline: input.Deadline}, err
	case "pod-add":
		if err := requireNames("pod", input.Pod, "fleet", input.Fleet); err != nil {
			return nil, err
		}
		pod, err := intern(input.Pod, s.pods)
		if err != nil {
			return nil, err
		}
		fleet, err := intern(input.Fleet, s.fleets)
		return core.PodAdd{
			Pod:       pod,
			PodName:   input.Pod,
			Fleet:     fleet,
			FleetName: input.Fleet,
			Capacity:  input.Capacity,
			Node:      input.Node,
		}, err
	case "pod-crash":
		pod, err := requiredIntern("pod", input.Pod, s.pods)
		return core.PodCrash{Pod: pod}, err
	case "tick":
		return core.Tick{Now: input.At}, nil
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnknownKind, input.Kind)
	}
}

func (s *decoderState) submission(command core.Command, metadata engine.Metadata) (engine.Submission, error) {
	if s.sequenceExhausted {
		return engine.Submission{}, ErrSequenceOverflow
	}
	submission := engine.Submission{Seq: s.nextSequence, Cmd: command, Meta: metadata}
	if s.nextSequence == ^uint64(0) {
		s.sequenceExhausted = true
	} else {
		s.nextSequence++
	}
	return submission, nil
}

func requiredIntern[T ~uint32](field, name string, registry map[string]T) (T, error) {
	var zero T
	if name == "" {
		return zero, fmt.Errorf("%w: %s", ErrMissingField, field)
	}
	return intern(name, registry)
}

func intern[T ~uint32](name string, registry map[string]T) (T, error) {
	if id, ok := registry[name]; ok {
		return id, nil
	}
	if uint64(len(registry)) > uint64(^uint32(0)) {
		var zero T
		return zero, ErrIDOverflow
	}
	id := T(uint32(len(registry)))
	registry[name] = id
	return id, nil
}

func requireNames(fieldsAndValues ...string) error {
	for index := 0; index < len(fieldsAndValues); index += 2 {
		if fieldsAndValues[index+1] == "" {
			return fmt.Errorf("%w: %s", ErrMissingField, fieldsAndValues[index])
		}
	}
	return nil
}

func parseKey(value string) (core.IdempotencyKey, error) {
	var key core.IdempotencyKey
	if len(value) != hex.EncodedLen(len(key)) {
		return key, ErrInvalidKey
	}
	for _, character := range []byte(value) {
		if character >= '0' && character <= '9' || character >= 'a' && character <= 'f' {
			continue
		}
		return key, ErrInvalidKey
	}
	if _, err := hex.Decode(key[:], []byte(value)); err != nil {
		return core.IdempotencyKey{}, fmt.Errorf("%w: %v", ErrInvalidKey, err)
	}
	return key, nil
}

func decodeStrictInput(line []byte) (CommandInput, error) {
	decoder := json.NewDecoder(bytes.NewReader(line))
	decoder.DisallowUnknownFields()
	var input CommandInput
	if err := decoder.Decode(&input); err != nil {
		return CommandInput{}, err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return CommandInput{}, errors.New("multiple JSON values on one line")
		}
		return CommandInput{}, err
	}
	return input, nil
}
