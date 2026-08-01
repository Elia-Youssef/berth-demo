package substrate

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"

	"github.com/Elia-Youssef/berth-demo/internal/core"
)

func TestSimulatorInventoryIsolationAndSorting(t *testing.T) {
	input := []PodInfo{
		{ID: 2, Name: "pod-c", Fleet: 1, FleetName: "amber", Capacity: 12, NodeID: 2},
		{ID: 0, Name: "pod-a", Fleet: 0, FleetName: "blue", Capacity: 8, NodeID: 1},
		{ID: 1, Name: "pod-b", Fleet: 0, FleetName: "blue", Capacity: 10, NodeID: 1},
	}
	simulator, err := NewSimulator(Config{Pods: input})
	if err != nil {
		t.Fatalf("NewSimulator: %v", err)
	}

	input[0].Name = "changed-input"
	input[1].Terminated = true

	first, err := simulator.Pods(context.Background())
	if err != nil {
		t.Fatalf("Pods: %v", err)
	}
	if got := []core.PodID{first[0].ID, first[1].ID, first[2].ID}; !reflect.DeepEqual(got, []core.PodID{0, 1, 2}) {
		t.Fatalf("pod order = %v, want [0 1 2]", got)
	}
	if first[2].Name != "pod-c" || first[0].Terminated {
		t.Fatalf("constructor retained input: %+v", first)
	}

	first[0].Name = "changed-output"
	first[1].Terminated = true
	second, err := simulator.Pods(context.Background())
	if err != nil {
		t.Fatalf("second Pods: %v", err)
	}
	if second[0].Name != "pod-a" || second[1].Terminated {
		t.Fatalf("Pods returned aliased storage: %+v", second)
	}
}

func TestNewSimulatorRejectsInvalidConfiguration(t *testing.T) {
	valid := PodInfo{ID: 0, Name: "pod-a", Fleet: 0, FleetName: "blue", Capacity: 8}
	tests := []Config{
		{Pods: []PodInfo{{ID: 0, FleetName: "blue", Capacity: 8}}},
		{Pods: []PodInfo{{ID: 0, Name: "pod-a", Capacity: 8}}},
		{Pods: []PodInfo{{ID: 0, Name: "pod-a", FleetName: "blue"}}},
		{Pods: []PodInfo{valid, {ID: 0, Name: "pod-b", Fleet: 0, FleetName: "blue", Capacity: 8}}},
		{Pods: []PodInfo{valid, {ID: 1, Name: "pod-a", Fleet: 0, FleetName: "blue", Capacity: 8}}},
		{Pods: []PodInfo{valid, {ID: 1, Name: "pod-b", Fleet: 0, FleetName: "other", Capacity: 8}}},
		{Pods: []PodInfo{valid, {ID: 1, Name: "pod-b", Fleet: 1, FleetName: "blue", Capacity: 8}}},
		{Pods: []PodInfo{{ID: 1, Name: "pod-a", Fleet: 0, FleetName: "blue", Capacity: 8}}},
		{Pods: []PodInfo{{ID: 0, Name: "pod-a", Fleet: 1, FleetName: "blue", Capacity: 8}}},
		{Pods: []PodInfo{valid, {ID: 1, Name: "pod-b", Fleet: 2, FleetName: "amber", Capacity: 8}}},
		{EventCount: 1, MaxStep: 1},
		{Pods: []PodInfo{valid}, EventCount: 1, MaxStep: 0},
		{Pods: []PodInfo{valid}, EventCount: 1, Start: core.Instant(1<<63 - 1), MaxStep: 1},
		{Pods: []PodInfo{valid}, EventCount: MaxEventCount + 1, MaxStep: 1},
	}

	for i, config := range tests {
		if _, err := NewSimulator(config); !errors.Is(err, errInvalidConfig) {
			t.Fatalf("case %d: error = %v, want invalid config", i, err)
		}
	}

	if _, err := NewSimulator(Config{MaxStep: -1}); err != nil {
		t.Fatalf("zero-event config unnecessarily rejected: %v", err)
	}
}

func TestSimulatorEventsAreSeededOrderedAndRepeatable(t *testing.T) {
	config := Config{
		Seed:       0x5eed,
		Pods:       testPods(),
		EventCount: 32,
		Start:      -10,
		MaxStep:    7,
	}
	first, err := NewSimulator(config)
	if err != nil {
		t.Fatalf("NewSimulator first: %v", err)
	}
	second, err := NewSimulator(config)
	if err != nil {
		t.Fatalf("NewSimulator second: %v", err)
	}

	firstEvents := collectEvents(first.Events(context.Background()))
	secondEvents := collectEvents(second.Events(context.Background()))
	if !reflect.DeepEqual(firstEvents, secondEvents) {
		t.Fatalf("same seed produced different events:\nfirst:  %+v\nsecond: %+v", firstEvents, secondEvents)
	}
	reorderedConfig := config
	reorderedConfig.Pods = []PodInfo{config.Pods[2], config.Pods[0], config.Pods[1]}
	reordered, err := NewSimulator(reorderedConfig)
	if err != nil {
		t.Fatalf("NewSimulator reordered: %v", err)
	}
	if got := collectEvents(reordered.Events(context.Background())); !reflect.DeepEqual(got, firstEvents) {
		t.Fatalf("input order changed event stream: %+v", got)
	}
	if len(firstEvents) != int(config.EventCount) {
		t.Fatalf("event count = %d, want %d", len(firstEvents), config.EventCount)
	}
	for i, event := range firstEvents {
		if event.Sequence != uint64(i)+1 {
			t.Fatalf("event %d sequence = %d", i, event.Sequence)
		}
		if i > 0 && event.Instant <= firstEvents[i-1].Instant {
			t.Fatalf("events not ordered: %+v then %+v", firstEvents[i-1], event)
		}
		previousInstant := config.Start
		if i > 0 {
			previousInstant = firstEvents[i-1].Instant
		}
		if step := event.Instant - previousInstant; step < 1 || step > config.MaxStep {
			t.Fatalf("event %d step = %d, want [1, %d]", i, step, config.MaxStep)
		}
		if event.Kind > EventDelayHeartbeat {
			t.Fatalf("event %d has invalid kind %d", i, event.Kind)
		}
		if event.Pod > 2 {
			t.Fatalf("event %d has unknown pod %s", i, event.Pod)
		}
	}

	differentConfig := config
	differentConfig.Seed++
	different, err := NewSimulator(differentConfig)
	if err != nil {
		t.Fatalf("NewSimulator different seed: %v", err)
	}
	if reflect.DeepEqual(firstEvents, collectEvents(different.Events(context.Background()))) {
		t.Fatal("different seeds produced identical event streams")
	}

	// Every traversal is independent; consuming one does not drain stored events.
	if got := collectEvents(first.Events(context.Background())); !reflect.DeepEqual(got, firstEvents) {
		t.Fatalf("second traversal differs: %+v", got)
	}
}

func TestSplitMix64SpecifiedStream(t *testing.T) {
	prng := splitMix64{}
	want := []uint64{
		0xe220a8397b1dcdaf,
		0x6e789e6aa1b965f4,
		0x06c45d188009454f,
	}
	for i, expected := range want {
		if got := prng.next(); got != expected {
			t.Fatalf("output %d = %#x, want %#x", i, got, expected)
		}
	}
}

func TestSimulatorContextCancellation(t *testing.T) {
	simulator, err := NewSimulator(Config{
		Seed:       1,
		Pods:       testPods(),
		EventCount: 4,
		MaxStep:    2,
	})
	if err != nil {
		t.Fatalf("NewSimulator: %v", err)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := simulator.Pods(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("Pods error = %v, want context canceled", err)
	}
	if err := simulator.Terminate(canceled, capability(t, 0)); !errors.Is(err, context.Canceled) {
		t.Fatalf("Terminate error = %v, want context canceled", err)
	}
	pods, err := simulator.Pods(context.Background())
	if err != nil {
		t.Fatalf("Pods after canceled termination: %v", err)
	}
	if pods[0].Terminated {
		t.Fatal("canceled termination mutated inventory")
	}
	if events := collectEvents(simulator.Events(canceled)); len(events) != 0 {
		t.Fatalf("pre-canceled stream emitted events: %+v", events)
	}

	streamContext, stop := context.WithCancel(context.Background())
	stream := simulator.Events(streamContext)
	if _, ok := <-stream; !ok {
		t.Fatal("event stream closed before first event")
	}
	stop()
	if _, ok := <-stream; ok {
		t.Fatal("event stream emitted after cancellation")
	}

	if pods, err := simulator.Pods(nil); !errors.Is(err, errNilContext) || pods != nil { //nolint:staticcheck // Explicit nil-boundary test.
		t.Fatalf("nil-context Pods = (%v, %v)", pods, err)
	}
	if err := simulator.Terminate(nil, capability(t, 0)); !errors.Is(err, errNilContext) { //nolint:staticcheck // Explicit nil-boundary test.
		t.Fatalf("nil-context Terminate error = %v", err)
	}
	if _, ok := <-simulator.Events(nil); ok { //nolint:staticcheck // Explicit nil-boundary test.
		t.Fatal("nil-context event stream was not closed")
	}
}

func TestSimulatorTerminationIsSafeAndIdempotent(t *testing.T) {
	simulator, err := NewSimulator(Config{Pods: testPods()})
	if err != nil {
		t.Fatalf("NewSimulator: %v", err)
	}

	if err := simulator.Terminate(context.Background(), nil); !errors.Is(err, errNilCapability) {
		t.Fatalf("nil capability error = %v", err)
	}
	if err := simulator.Terminate(context.Background(), capability(t, 99)); !errors.Is(err, errUnknownPod) {
		t.Fatalf("unknown pod error = %v", err)
	}

	capability := capability(t, 1)
	if err := simulator.Terminate(context.Background(), capability); err != nil {
		t.Fatalf("first Terminate: %v", err)
	}
	if err := simulator.Terminate(context.Background(), capability); err != nil {
		t.Fatalf("idempotent Terminate: %v", err)
	}
	pods, err := simulator.Pods(context.Background())
	if err != nil {
		t.Fatalf("Pods: %v", err)
	}
	if pods[0].Terminated || !pods[1].Terminated || pods[2].Terminated {
		t.Fatalf("termination changed wrong inventory rows: %+v", pods)
	}
}

func TestSimulatorConcurrentCalls(t *testing.T) {
	simulator, err := NewSimulator(Config{
		Seed:       7,
		Pods:       testPods(),
		EventCount: 8,
		MaxStep:    3,
	})
	if err != nil {
		t.Fatalf("NewSimulator: %v", err)
	}
	capabilities := []core.Evictable{
		capability(t, 0),
		capability(t, 1),
		capability(t, 2),
	}

	var wait sync.WaitGroup
	for i := 0; i < 24; i++ {
		wait.Add(3)
		go func(index int) {
			defer wait.Done()
			if err := simulator.Terminate(context.Background(), capabilities[index%len(capabilities)]); err != nil {
				t.Errorf("Terminate: %v", err)
			}
		}(i)
		go func() {
			defer wait.Done()
			pods, err := simulator.Pods(context.Background())
			if err != nil {
				t.Errorf("Pods: %v", err)
				return
			}
			if len(pods) != 3 {
				t.Errorf("Pods length = %d", len(pods))
			}
		}()
		go func() {
			defer wait.Done()
			if got := len(collectEvents(simulator.Events(context.Background()))); got != 8 {
				t.Errorf("event count = %d", got)
			}
		}()
	}
	wait.Wait()
}

func testPods() []PodInfo {
	return []PodInfo{
		{ID: 0, Name: "pod-a", Fleet: 0, FleetName: "blue", Capacity: 8, NodeID: 1},
		{ID: 1, Name: "pod-b", Fleet: 0, FleetName: "blue", Capacity: 10, NodeID: 1},
		{ID: 2, Name: "pod-c", Fleet: 1, FleetName: "amber", Capacity: 12, NodeID: 2},
	}
}

func collectEvents(stream <-chan Event) []Event {
	var events []Event
	for event := range stream {
		events = append(events, event)
	}
	return events
}

func capability(t *testing.T, id core.PodID) core.Evictable {
	t.Helper()
	capability, err := core.NewEvictable(core.Pod{ID: id, Draining: true})
	if err != nil {
		t.Fatalf("NewEvictable: %v", err)
	}
	return capability
}
