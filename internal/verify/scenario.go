// Package verify compares replayed state with scenario and journal evidence.
package verify

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/Elia-Youssef/berth-demo/internal/api"
	"github.com/Elia-Youssef/berth-demo/internal/core"
	"github.com/Elia-Youssef/berth-demo/internal/engine"
	"github.com/Elia-Youssef/berth-demo/internal/substrate"
)

const (
	// CanonicalScenarioPath is the only scenario eligible for a baseline freeze.
	CanonicalScenarioPath = "demo/matchday.jsonl"
	// BaselinePath is read by the CLI; this package never writes it.
	BaselinePath = "demo/baseline.json"
)

var canonicalBeats = []string{
	"fleet-pod-0", "fleet-pod-1", "fleet-pod-2", "fleet-pod-3",
	"normal-placement", "pod-id-tiebreak", "packed-placement", "node-fill-placement",
	"allocation-ack-lost", "allocation-retry-replayed", "reservation-expired",
	"capacity-exhausted", "cordoned-placement", "rejected-key-recovers", "game-server-crashed",
	"stale-heartbeat-rejected", "reconnect-within-window", "reconnect-window-closed",
	"drain-live-refused", "drain-evictable", "final-state",
}

const (
	canonicalSeed    uint64       = 1301
	canonicalStart   core.Instant = 0
	canonicalMaxStep core.Instant = 20
)

// Observation is one externally inspectable scenario command result. Suppressed means the
// simulated caller did not receive its otherwise normal engine response.
type Observation struct {
	Beat       string
	Sequence   uint64
	Version    uint64
	Kind       string
	Accepted   bool
	Replayed   bool
	Suppressed bool
	Reason     string
}

// Summary is the compact, deterministic scenario result used by replay and demo stdout.
type Summary struct {
	Lines       int    `json:"lines"`
	Commands    int    `json:"commands"`
	Results     int    `json:"results"`
	Frames      int    `json:"frames"`
	Version     string `json:"version"`
	Fingerprint string `json:"fingerprint"`
}

// RunResult retains an open fenced engine so callers may serve its immutable history before
// shutting down the journal. BuildManifest is called only after shutdown, with its final byte size.
type RunResult struct {
	Engine       *engine.Fenced
	Decoder      *api.Decoder
	Simulator    *substrate.Simulator
	Summary      Summary
	Observations []Observation
	scenarioSHA  string
	rejections   map[string]uint64
	effects      map[string]core.Effect
	preStates    map[string]*core.State
	postStates   map[string]*core.State
	inputs       map[string]api.CommandInput
}

type plannedItem struct {
	instant  core.Instant
	rank     uint8
	sequence uint64
	input    *api.JSONLInput
	event    *substrate.Event
}

// RunScenario executes the one frozen JSONL incident through the shared state-aware decoder.
func RunScenario(ctx context.Context, scenario []byte, store engine.JournalStore) (_ *RunResult, err error) {
	if ctx == nil || store == nil {
		return nil, errors.New("scenario requires context and journal store")
	}
	inputs, err := api.DecodeJSONLInputs(bytes.NewReader(scenario))
	if err != nil {
		return nil, err
	}
	if err := validateInputBeats(inputs); err != nil {
		return nil, err
	}
	sim, events, err := canonicalSimulator(ctx)
	if err != nil {
		return nil, err
	}
	plan, err := mergePlan(inputs, events)
	if err != nil {
		return nil, err
	}
	fenced, err := engine.NewFenced(engine.Config{
		Journal: store, Origin: canonicalStart, FirstSequence: 0, Terminator: sim,
		QueueCapacity: 64, ReorderWindow: 8192, BatchSize: 16, BatchWait: 0,
		TerminationRetry: time.Millisecond, TerminationTimeout: time.Second,
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = fenced.Shutdown(context.Background())
		}
	}()
	result := &RunResult{Engine: fenced, Decoder: api.NewDecoder(0), Simulator: sim, rejections: make(map[string]uint64), effects: make(map[string]core.Effect), preStates: make(map[string]*core.State), postStates: make(map[string]*core.State), inputs: make(map[string]api.CommandInput)}
	sum := sha256.Sum256(scenario)
	result.scenarioSHA = fmt.Sprintf("%x", sum[:])
	result.Summary.Lines = len(inputs)

	var (
		dropArmed, dropSeen, delayArmed, delaySeen, crashSeen bool
		queued                                                *api.JSONLInput
		lostOutcome                                           *core.Outcome
	)
	for _, item := range plan {
		if item.event != nil {
			switch item.event.Kind {
			case substrate.EventDropAck:
				if dropArmed || !matchesInput(inputs, item.instant, "allocation-ack-lost", "allocate") {
					return nil, fmt.Errorf("drop acknowledgement directive does not match its target")
				}
				dropArmed = true
			case substrate.EventDelayHeartbeat:
				if delayArmed || !matchesInputPod(inputs, item.instant, "stale-heartbeat-rejected", "heartbeat", "pod-0") {
					return nil, fmt.Errorf("delayed heartbeat directive does not match its target")
				}
				delayArmed = true
			case substrate.EventPodCrash:
				crash := api.CommandInput{At: item.instant, Kind: "pod-crash", Pod: "pod-0", Beat: "game-server-crashed"}
				observation, outcome, submitErr := result.submit(ctx, crash, false)
				if submitErr != nil || !observation.Accepted || outcome == nil {
					return nil, fmt.Errorf("generated crash: %w", submitErr)
				}
				crashSeen = true
				if queued == nil {
					return nil, errors.New("generated crash had no delayed heartbeat to release")
				}
				released := queued.Input
				released.At = item.instant
				observation, _, submitErr = result.submit(ctx, released, false)
				if submitErr != nil || observation.Accepted || observation.Reason != core.StaleEpoch.String() {
					return nil, fmt.Errorf("released heartbeat did not receive stale epoch: %w", submitErr)
				}
				queued = nil
			default:
				return nil, errors.New("unknown substrate event")
			}
			continue
		}

		input := item.input
		if input.Input.Beat == "stale-heartbeat-rejected" {
			if !delayArmed || delaySeen || input.Input.At != item.instant {
				return nil, errors.New("delayed heartbeat was not armed exactly once")
			}
			copy := *input
			queued, delaySeen = &copy, true
			continue
		}
		suppressed := input.Input.Beat == "allocation-ack-lost"
		if suppressed && (!dropArmed || dropSeen) {
			return nil, errors.New("dropped acknowledgement was not armed exactly once")
		}
		observation, outcome, submitErr := result.submit(ctx, input.Input, suppressed)
		if submitErr != nil {
			return nil, &api.DecodeError{Line: input.Line, Err: submitErr}
		}
		if suppressed {
			if !observation.Accepted || observation.Replayed || outcome == nil || outcome.Pod != 0 {
				return nil, errors.New("dropped acknowledgement target was not a fresh pod-0 allocation")
			}
			lostOutcome, dropSeen = outcome, true
		}
		if input.Input.Beat == "allocation-retry-replayed" {
			if !observation.Accepted || !observation.Replayed || lostOutcome == nil || outcome == nil || *lostOutcome != *outcome {
				return nil, errors.New("allocation retry was not a byte-identical replay")
			}
		}
	}
	if !dropSeen || !delaySeen || !crashSeen || queued != nil {
		return nil, errors.New("scenario left a transport directive unresolved")
	}
	if err := validateStory(result); err != nil {
		return nil, err
	}
	head := fenced.Snapshot()
	result.Summary.Version = strconv.FormatUint(head.Version(), 10)
	result.Summary.Fingerprint = fmt.Sprintf("0x%016x", head.Fingerprint())
	return result, nil
}

func canonicalSimulator(ctx context.Context) (*substrate.Simulator, []substrate.Event, error) {
	pods := []substrate.PodInfo{
		{ID: 0, Name: "pod-0", Fleet: 0, FleetName: "eu-west-1 / shooter-v3", Capacity: 30, NodeID: 0},
		{ID: 1, Name: "pod-1", Fleet: 0, FleetName: "eu-west-1 / shooter-v3", Capacity: 30, NodeID: 0},
		{ID: 2, Name: "pod-2", Fleet: 0, FleetName: "eu-west-1 / shooter-v3", Capacity: 30, NodeID: 1},
		{ID: 3, Name: "pod-3", Fleet: 0, FleetName: "eu-west-1 / shooter-v3", Capacity: 30, NodeID: 1},
	}
	sim, err := substrate.NewSimulator(substrate.Config{Seed: canonicalSeed, Pods: pods, EventCount: 3, Start: canonicalStart, MaxStep: canonicalMaxStep})
	if err != nil {
		return nil, nil, err
	}
	events := make([]substrate.Event, 0, 3)
	for event := range sim.Events(ctx) {
		events = append(events, event)
	}
	if len(events) != 3 || events[0].Kind != substrate.EventDropAck || events[1].Kind != substrate.EventDelayHeartbeat || events[2].Kind != substrate.EventPodCrash || events[0].Pod != 0 || events[1].Pod != 0 || events[2].Pod != 0 {
		return nil, nil, errors.New("canonical simulator seed does not produce the frozen fault shape")
	}
	return sim, events, nil
}

func mergePlan(inputs []api.JSONLInput, events []substrate.Event) ([]plannedItem, error) {
	plan := make([]plannedItem, 0, len(inputs)+len(events))
	for index := range events {
		event := events[index]
		plan = append(plan, plannedItem{instant: event.Instant, rank: 0, sequence: event.Sequence, event: &event})
	}
	for index := range inputs {
		input := &inputs[index]
		plan = append(plan, plannedItem{instant: input.Input.At, rank: 1, sequence: uint64(input.Line), input: input})
	}
	slices.SortFunc(plan, func(a, b plannedItem) int {
		if a.instant != b.instant {
			if a.instant < b.instant {
				return -1
			}
			return 1
		}
		if a.rank != b.rank {
			if a.rank < b.rank {
				return -1
			}
			return 1
		}
		if a.sequence < b.sequence {
			return -1
		}
		if a.sequence > b.sequence {
			return 1
		}
		return 0
	})
	return plan, nil
}

func matchesInput(inputs []api.JSONLInput, instant core.Instant, beat, kind string) bool {
	count := 0
	for _, input := range inputs {
		if input.Input.At == instant && input.Input.Beat == beat && input.Input.Kind == kind {
			count++
		}
	}
	return count == 1
}

func matchesInputPod(inputs []api.JSONLInput, instant core.Instant, beat, kind, pod string) bool {
	count := 0
	for _, input := range inputs {
		if input.Input.At == instant && input.Input.Beat == beat && input.Input.Kind == kind && input.Input.Pod == pod {
			count++
		}
	}
	return count == 1
}

func validateInputBeats(inputs []api.JSONLInput) error {
	seen := make(map[string]bool, len(canonicalBeats))
	previous := -1
	for _, input := range inputs {
		beat := input.Input.Beat
		if beat == "" {
			continue
		}
		position := slices.Index(canonicalBeats, beat)
		// The transport-held heartbeat is intentionally read at its original
		// instant and observed only after the later generated crash.
		if position < 0 || beat == "game-server-crashed" || seen[beat] || (beat != "stale-heartbeat-rejected" && position <= previous) {
			return fmt.Errorf("line %d: invalid beat %q", input.Line, beat)
		}
		seen[beat] = true
		if beat != "stale-heartbeat-rejected" {
			previous = position
		}
	}
	for _, beat := range canonicalBeats {
		if beat == "game-server-crashed" {
			continue
		}
		if !seen[beat] {
			return fmt.Errorf("missing required beat %q", beat)
		}
	}
	return nil
}

func (r *RunResult) submit(ctx context.Context, input api.CommandInput, suppressed bool) (Observation, *core.Outcome, error) {
	pre := r.Engine.Snapshot()
	groups, _, err := r.Decoder.DecodeBatch([]api.CommandInput{input}, r.Engine.Snapshot())
	if err != nil {
		return Observation{}, nil, err
	}
	group := groups[0]
	submissions := make([]engine.Submission, len(group))
	for i := range group {
		submissions[i] = group[i].Submission
	}
	results, err := r.Engine.Submit(ctx, submissions)
	if err != nil {
		return Observation{}, nil, err
	}
	if len(results) != len(group) {
		return Observation{}, nil, errors.New("engine did not align scenario results")
	}
	r.Summary.Commands += len(submissions)
	r.Summary.Results += len(results)
	for i := range results {
		if !resultEqual(group[i].Result, results[i]) {
			return Observation{}, nil, errors.New("scenario projection diverged from engine")
		}
		if results[i].Err == nil {
			r.Summary.Frames++
		}
	}
	last := group[len(group)-1]
	lastResult := results[len(results)-1]
	obs := Observation{Beat: input.Beat, Sequence: last.Submission.Seq, Version: last.Version, Kind: input.Kind, Accepted: lastResult.Err == nil, Replayed: lastResult.Effect.Replayed, Suppressed: suppressed}
	if lastResult.Err != nil {
		var rejection *core.RejectionError
		if !errors.As(lastResult.Err, &rejection) {
			return Observation{}, nil, lastResult.Err
		}
		obs.Reason = rejection.Reason.String()
		r.rejections[obs.Reason]++
	}
	if input.Beat != "" {
		r.Observations = append(r.Observations, obs)
		r.effects[input.Beat] = lastResult.Effect
		r.preStates[input.Beat] = pre
		r.postStates[input.Beat] = r.Engine.Snapshot()
		r.inputs[input.Beat] = input
	}
	return obs, lastResult.Outcome, nil
}

func resultEqual(a, b engine.Result) bool {
	if (a.Outcome == nil) != (b.Outcome == nil) || !reflect.DeepEqual(a.Effect, b.Effect) {
		return false
	}
	if a.Outcome != nil && *a.Outcome != *b.Outcome {
		return false
	}
	var ar, br *core.RejectionError
	if errors.As(a.Err, &ar) != errors.As(b.Err, &br) {
		return false
	}
	if ar != nil && *ar != *br {
		return false
	}
	return (a.Err == nil) == (b.Err == nil)
}

func validateStory(r *RunResult) error {
	if len(r.Observations) != len(canonicalBeats) {
		return fmt.Errorf("observed %d beats, want %d", len(r.Observations), len(canonicalBeats))
	}
	byBeat := make(map[string]Observation, len(r.Observations))
	for i, observation := range r.Observations {
		if observation.Beat != canonicalBeats[i] {
			return fmt.Errorf("beat order %q", observation.Beat)
		}
		byBeat[observation.Beat] = observation
	}
	if !byBeat["allocation-ack-lost"].Accepted || !byBeat["allocation-ack-lost"].Suppressed || !byBeat["allocation-retry-replayed"].Replayed {
		return errors.New("dropped acknowledgement story is incomplete")
	}
	if !byBeat["normal-placement"].Accepted {
		return errors.New("normal placement was not accepted")
	}
	if byBeat["capacity-exhausted"].Reason != core.CapacityExhausted.String() || byBeat["stale-heartbeat-rejected"].Reason != core.StaleEpoch.String() || byBeat["reconnect-window-closed"].Reason != core.ReconnectWindowClosed.String() {
		return errors.New("required typed rejection absent")
	}
	if !byBeat["game-server-crashed"].Accepted || !byBeat["reconnect-within-window"].Accepted || !byBeat["drain-evictable"].Accepted || !byBeat["rejected-key-recovers"].Accepted {
		return errors.New("required recovery beat rejected")
	}
	if !firstCandidateIs(r.effects["pod-id-tiebreak"], 0) || !firstCandidateIs(r.effects["packed-placement"], 0) || !firstCandidateIs(r.effects["node-fill-placement"], 1) {
		return errors.New("placement tie-break evidence is incomplete")
	}
	tieZero, tieZeroOK := candidateByPod(r.effects["pod-id-tiebreak"], 0)
	if !tieZeroOK || tieZero.Rejected != nil {
		return errors.New("pod ID tie-break did not have equal eligible candidates")
	}
	for _, candidate := range r.effects["pod-id-tiebreak"].Candidates {
		if candidate.Pod == 0 {
			continue
		}
		if candidate.Rejected != nil || candidate.Remaining != tieZero.Remaining || candidate.NodeFill != tieZero.NodeFill {
			return errors.New("pod ID tie-break did not compare every equal eligible pod")
		}
	}
	packedOther, packedOtherOK := candidateByPod(r.effects["packed-placement"], 1)
	packedWinner, packedWinnerOK := candidateByPod(r.effects["packed-placement"], 0)
	nodeLoser, nodeLoserOK := candidateByPod(r.effects["node-fill-placement"], 0)
	if !packedOtherOK || !packedWinnerOK || !nodeLoserOK || packedOther.Remaining <= packedWinner.Remaining || nodeLoser.Rejected == nil {
		return errors.New("packed or node-fill candidate evidence is inconsistent")
	}
	nodeWinner, nodeWinnerOK := candidateByPod(r.effects["node-fill-placement"], 1)
	nodePeer, nodePeerOK := candidateByPod(r.effects["node-fill-placement"], 2)
	if !nodeWinnerOK || !nodePeerOK || nodeWinner.Remaining != nodePeer.Remaining || nodeWinner.NodeFill <= nodePeer.NodeFill || nodeLoser.Rejected.Reason != core.CapacityExhausted {
		return errors.New("node fill tie-break did not retain its evidence")
	}
	cordoned, ok := candidateByPod(r.effects["cordoned-placement"], 1)
	if !ok || cordoned.Rejected == nil || cordoned.Rejected.Reason != core.PodCordoned || !firstCandidateIs(r.effects["cordoned-placement"], 0) {
		return errors.New("cordoned pod was not a visible typed loser")
	}
	if len(r.effects["reservation-expired"].Reclaimed) == 0 {
		return errors.New("reservation expiry reclaimed no capacity")
	}
	capacity := r.effects["capacity-exhausted"]
	if len(capacity.Candidates) == 0 || capacity.Candidates[0].Rejected == nil || capacity.Candidates[0].Rejected.Reason != core.CapacityExhausted || capacity.Candidates[0].Rejected.Requested <= capacity.Candidates[0].Rejected.FreeSeats {
		return errors.New("capacity rejection lacks checkable requested/free arithmetic")
	}
	if !sameAllocationIntent(r.inputs["capacity-exhausted"], r.inputs["rejected-key-recovers"]) {
		return errors.New("recovered allocation did not retain the rejected intent and key")
	}
	crash := r.effects["game-server-crashed"]
	if len(crash.Placed) == 0 || len(crash.Displaced) != 0 {
		return fmt.Errorf("crash did not re-place its complete roster: %#v", crash)
	}
	for _, placement := range crash.Placed {
		if placement.Pod == 0 {
			return errors.New("crash re-placed a fenced stale pod")
		}
	}
	if !crashRostersMatch(r.preStates["game-server-crashed"], r.postStates["game-server-crashed"], crash) {
		return errors.New("crash did not advance epoch and preserve every displaced roster")
	}
	withinPre, withinPost := r.preStates["reconnect-within-window"], r.postStates["reconnect-within-window"]
	closedPre := r.preStates["reconnect-window-closed"]
	if !holdState(withinPre, "bravo", "bravo-1", true) || holdExists(withinPost, "bravo", "bravo-1") || !holdState(closedPre, "bravo", "bravo-1", false) {
		return errors.New("reconnect hold lifecycle is incomplete")
	}
	livePre, evictablePre := r.preStates["drain-live-refused"], r.preStates["drain-evictable"]
	if !hasLiveSeats(livePre, 3) || hasLiveSeats(evictablePre, 0) {
		return errors.New("drain preconditions are inconsistent")
	}
	if !byBeat["drain-live-refused"].Accepted || len(r.effects["drain-live-refused"].Terminate) != 0 || len(r.effects["drain-evictable"].Terminate) != 1 || r.effects["drain-evictable"].Terminate[0].PodID() != 0 {
		return errors.New("drain termination boundary is inconsistent")
	}
	partition := finalManifest(r.Engine.Snapshot()).Partition
	if partition.Free == 0 || partition.Reserved == 0 || partition.Occupied == 0 || partition.HeldForReconnect == 0 || partition.Draining == 0 {
		return errors.New("final state does not expose every bucket")
	}
	return nil
}

func sameAllocationIntent(a, b api.CommandInput) bool {
	if a.Kind != "allocate" || b.Kind != "allocate" {
		return false
	}
	a.At, a.Beat, a.Note = 0, "", ""
	b.At, b.Beat, b.Note = 0, "", ""
	return reflect.DeepEqual(a, b)
}

func crashRostersMatch(before, after *core.State, effect core.Effect) bool {
	if before == nil || after == nil {
		return false
	}
	beforePods, afterPods := before.Pods(), after.Pods()
	if len(beforePods) == 0 || len(afterPods) == 0 || afterPods[0].Epoch <= beforePods[0].Epoch {
		return false
	}
	want := make(map[core.SessionID]core.Session)
	for _, session := range before.Sessions() {
		if session.Placed && session.Pod == 0 {
			want[session.ID] = session
		}
	}
	if len(want) == 0 || len(effect.Placed) != len(want) {
		return false
	}
	for _, placement := range effect.Placed {
		session, ok := want[placement.Session]
		if !ok || placement.Pod == 0 || !slices.Equal(placement.Players, session.Players) {
			return false
		}
		delete(want, placement.Session)
	}
	return len(want) == 0
}

func holdState(state *core.State, sessionName, playerName string, open bool) bool {
	if state == nil {
		return false
	}
	for _, hold := range state.Holds() {
		session, sessionOK := state.SessionName(hold.Session)
		player, playerOK := state.PlayerName(hold.Player)
		if sessionOK && playerOK && session == sessionName && player == playerName && hold.Open == open {
			return true
		}
	}
	return false
}
func holdExists(state *core.State, sessionName, playerName string) bool {
	return holdState(state, sessionName, playerName, true) || holdState(state, sessionName, playerName, false)
}
func hasLiveSeats(state *core.State, pod core.PodID) bool {
	for _, value := range state.Pods() {
		if value.ID == pod {
			return value.Occ.Count(core.Occupied)+value.Occ.Count(core.Reserved)+value.Occ.Count(core.HeldForReconnect) != 0
		}
	}
	return false
}

func firstCandidateIs(effect core.Effect, pod core.PodID) bool {
	return len(effect.Candidates) != 0 && effect.Candidates[0].Pod == pod && effect.Candidates[0].Rejected == nil
}

func candidateByPod(effect core.Effect, pod core.PodID) (core.Candidate, bool) {
	for _, candidate := range effect.Candidates {
		if candidate.Pod == pod {
			return candidate, true
		}
	}
	return core.Candidate{}, false
}

// Manifest is the schema-versioned deterministic baseline data. Ordered slices avoid map order.
type Manifest struct {
	Schema         int             `json:"schema"`
	ScenarioSHA256 string          `json:"scenario_sha256"`
	Lines          int             `json:"lines"`
	Commands       int             `json:"commands"`
	Results        int             `json:"results"`
	Rejections     []RejectionRow  `json:"rejections"`
	Journal        JournalManifest `json:"journal"`
	Beats          []BeatManifest  `json:"beats"`
	Final          FinalManifest   `json:"final"`
}
type RejectionRow struct {
	Reason string `json:"reason"`
	Count  string `json:"count"`
}
type JournalManifest struct {
	Frames int    `json:"frames"`
	Bytes  string `json:"bytes"`
}
type BeatManifest struct {
	Name     string `json:"name"`
	Sequence string `json:"sequence"`
	Version  string `json:"version"`
	Accepted bool   `json:"accepted"`
	Replayed bool   `json:"replayed"`
}
type PartitionManifest struct {
	Free             uint32 `json:"free"`
	Reserved         uint32 `json:"reserved"`
	Occupied         uint32 `json:"occupied"`
	HeldForReconnect uint32 `json:"held_for_reconnect"`
	Draining         uint32 `json:"draining"`
}
type PodManifest struct {
	ID        uint32            `json:"id"`
	Name      string            `json:"name"`
	Node      uint32            `json:"node"`
	Epoch     uint32            `json:"epoch"`
	Cordoned  bool              `json:"cordoned"`
	Draining  bool              `json:"draining"`
	Capacity  uint32            `json:"capacity"`
	Partition PartitionManifest `json:"partition"`
}
type FinalManifest struct {
	Version     string            `json:"version"`
	Fingerprint string            `json:"fingerprint"`
	Partition   PartitionManifest `json:"partition"`
	Pods        []PodManifest     `json:"pods"`
}

// BuildManifest forms deterministic evidence after the caller has shut down the engine and measured
// the complete verified journal byte length, including its header.
func (r *RunResult) BuildManifest(journalBytes uint64) (Manifest, error) {
	if r == nil || r.Engine == nil {
		return Manifest{}, errors.New("nil scenario result")
	}
	head := r.Engine.Snapshot()
	if head == nil {
		return Manifest{}, errors.New("scenario has no head")
	}
	manifest := Manifest{Schema: 1, ScenarioSHA256: r.scenarioSHA, Lines: r.Summary.Lines, Commands: r.Summary.Commands, Results: r.Summary.Results, Journal: JournalManifest{Frames: r.Summary.Frames, Bytes: strconv.FormatUint(journalBytes, 10)}, Final: finalManifest(head)}
	reasons := make([]string, 0, len(r.rejections))
	for reason := range r.rejections {
		reasons = append(reasons, reason)
	}
	sort.Strings(reasons)
	for _, reason := range reasons {
		manifest.Rejections = append(manifest.Rejections, RejectionRow{Reason: reason, Count: strconv.FormatUint(r.rejections[reason], 10)})
	}
	byBeat := make(map[string]Observation, len(r.Observations))
	for _, observation := range r.Observations {
		byBeat[observation.Beat] = observation
	}
	for _, name := range canonicalBeats {
		observation, ok := byBeat[name]
		if !ok {
			return Manifest{}, fmt.Errorf("missing observation %q", name)
		}
		manifest.Beats = append(manifest.Beats, BeatManifest{Name: name, Sequence: strconv.FormatUint(observation.Sequence, 10), Version: strconv.FormatUint(observation.Version, 10), Accepted: observation.Accepted, Replayed: observation.Replayed})
	}
	return manifest, nil
}

func finalManifest(state *core.State) FinalManifest {
	result := FinalManifest{Version: strconv.FormatUint(state.Version(), 10), Fingerprint: fmt.Sprintf("0x%016x", state.Fingerprint())}
	for _, pod := range state.Pods() {
		partition := partitionOf(pod.Occ)
		result.Partition.Free += partition.Free
		result.Partition.Reserved += partition.Reserved
		result.Partition.Occupied += partition.Occupied
		result.Partition.HeldForReconnect += partition.HeldForReconnect
		result.Partition.Draining += partition.Draining
		name, _ := state.PodName(pod.ID)
		result.Pods = append(result.Pods, PodManifest{ID: uint32(pod.ID), Name: name, Node: pod.NodeID, Epoch: uint32(pod.Epoch), Cordoned: pod.Cordoned, Draining: pod.Draining, Capacity: uint32(pod.Capacity), Partition: partition})
	}
	return result
}
func partitionOf(occ core.Occupancy) PartitionManifest {
	return PartitionManifest{Free: uint32(occ.Count(core.Free)), Reserved: uint32(occ.Count(core.Reserved)), Occupied: uint32(occ.Count(core.Occupied)), HeldForReconnect: uint32(occ.Count(core.HeldForReconnect)), Draining: uint32(occ.Count(core.Draining))}
}

// MarshalManifest applies the frozen readable encoding, including a terminal LF.
func MarshalManifest(manifest Manifest) ([]byte, error) {
	encoded, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(encoded, '\n'), nil
}

// CompareManifest rejects any baseline byte drift from the frozen canonical encoding.
func CompareManifest(observed Manifest, baseline []byte) error {
	encoded, err := MarshalManifest(observed)
	if err != nil {
		return err
	}
	if !bytes.Equal(encoded, baseline) {
		return errors.New("baseline drift")
	}
	return nil
}
