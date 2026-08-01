package substrate

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"

	"github.com/Elia-Youssef/berth-demo/internal/core"
)

var (
	errInvalidConfig = errors.New("substrate: invalid simulator config")
	errNilCapability = errors.New("substrate: nil eviction capability")
	errUnknownPod    = errors.New("substrate: unknown pod")
	errNilContext    = errors.New("substrate: nil context")
)

// MaxEventCount bounds the simulator's eager event precomputation.
const MaxEventCount uint32 = 1 << 20

// PodInfo describes one game-server process known to the substrate.
type PodInfo struct {
	ID         core.PodID
	Name       string
	Fleet      core.FleetID
	FleetName  string
	Capacity   uint16
	NodeID     uint32
	Terminated bool
}

// EventKind identifies a simulated external fault.
type EventKind uint8

const (
	// EventPodCrash reports a simulated pod failure.
	EventPodCrash EventKind = iota
	// EventDropAck reports a simulated lost allocation acknowledgement.
	EventDropAck
	// EventDelayHeartbeat reports a simulated late pod heartbeat.
	EventDelayHeartbeat
)

const eventKindCount = uint64(EventDelayHeartbeat) + 1

// Event is an immutable, logically ordered simulated fault.
type Event struct {
	Sequence uint64
	Instant  core.Instant
	Kind     EventKind
	Pod      core.PodID
}

// Config defines a deterministic simulated substrate.
type Config struct {
	Seed       uint64
	Pods       []PodInfo
	EventCount uint32
	Start      core.Instant
	MaxStep    core.Instant
}

// Substrate is the game-server compute boundary used by the engine.
type Substrate interface {
	Pods(ctx context.Context) ([]PodInfo, error)
	Terminate(ctx context.Context, capability core.Evictable) error
	Events(ctx context.Context) <-chan Event
}

// Simulator is a concurrency-safe deterministic implementation of Substrate.
type Simulator struct {
	mu     sync.RWMutex
	pods   []PodInfo
	events []Event
}

var _ Substrate = (*Simulator)(nil)

// NewSimulator validates and clones the inventory, then precomputes its fault stream.
func NewSimulator(config Config) (*Simulator, error) {
	pods := slices.Clone(config.Pods)
	slices.SortFunc(pods, func(a, b PodInfo) int {
		return comparePodID(a.ID, b.ID)
	})

	if err := validatePods(pods); err != nil {
		return nil, err
	}
	if config.EventCount > MaxEventCount {
		return nil, fmt.Errorf("%w: event count exceeds %d", errInvalidConfig, MaxEventCount)
	}
	if config.EventCount > 0 {
		if len(pods) == 0 {
			return nil, fmt.Errorf("%w: events require at least one pod", errInvalidConfig)
		}
		if config.MaxStep <= 0 {
			return nil, fmt.Errorf("%w: max step must be positive", errInvalidConfig)
		}
	}

	events, err := generateEvents(config, pods)
	if err != nil {
		return nil, err
	}

	return &Simulator{pods: pods, events: events}, nil
}

// Pods returns an isolated snapshot of the sorted substrate inventory.
func (s *Simulator) Pods(ctx context.Context) ([]PodInfo, error) {
	if ctx == nil {
		return nil, errNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return slices.Clone(s.pods), nil
}

// Terminate marks the pod named by a sealed core capability as terminated.
func (s *Simulator) Terminate(ctx context.Context, capability core.Evictable) error {
	if ctx == nil {
		return errNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if capability == nil {
		return errNilCapability
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}

	id := capability.PodID()
	index := sort.Search(len(s.pods), func(i int) bool {
		return uint32(s.pods[i].ID) >= uint32(id)
	})
	if index == len(s.pods) || s.pods[index].ID != id {
		return fmt.Errorf("%w: %s", errUnknownPod, id)
	}

	// Setting the same value again deliberately makes retry idempotent.
	s.pods[index].Terminated = true
	return nil
}

// Events returns an independent traversal of the immutable event stream.
func (s *Simulator) Events(ctx context.Context) <-chan Event {
	stream := make(chan Event)
	if ctx == nil {
		close(stream)
		return stream
	}

	go func() {
		defer close(stream)
		for _, event := range s.events {
			if ctx.Err() != nil {
				return
			}
			select {
			case <-ctx.Done():
				return
			case stream <- event:
			}
		}
	}()
	return stream
}

func validatePods(pods []PodInfo) error {
	var nextFleet core.FleetID
	for i, pod := range pods {
		if uint64(pod.ID) != uint64(i) {
			return fmt.Errorf("%w: pod IDs must be dense from zero", errInvalidConfig)
		}
		if pod.Fleet > nextFleet {
			return fmt.Errorf("%w: fleet IDs must first appear densely from zero", errInvalidConfig)
		}
		if pod.Fleet == nextFleet {
			nextFleet++
		}
		if pod.Name == "" {
			return fmt.Errorf("%w: pod %s has an empty name", errInvalidConfig, pod.ID)
		}
		if pod.FleetName == "" {
			return fmt.Errorf("%w: pod %s has an empty fleet name", errInvalidConfig, pod.ID)
		}
		if pod.Capacity == 0 {
			return fmt.Errorf("%w: pod %s has zero capacity", errInvalidConfig, pod.ID)
		}
		if i > 0 && pods[i-1].ID == pod.ID {
			return fmt.Errorf("%w: duplicate pod ID %s", errInvalidConfig, pod.ID)
		}

		for j := 0; j < i; j++ {
			other := pods[j]
			if other.Name == pod.Name {
				return fmt.Errorf("%w: duplicate pod name %q", errInvalidConfig, pod.Name)
			}
			if other.Fleet == pod.Fleet && other.FleetName != pod.FleetName {
				return fmt.Errorf("%w: fleet %s has conflicting names", errInvalidConfig, pod.Fleet)
			}
			if other.Fleet != pod.Fleet && other.FleetName == pod.FleetName {
				return fmt.Errorf("%w: fleet name %q has conflicting IDs", errInvalidConfig, pod.FleetName)
			}
		}
	}
	return nil
}

func generateEvents(config Config, pods []PodInfo) ([]Event, error) {
	if config.EventCount == 0 {
		return nil, nil
	}

	prng := splitMix64{state: config.Seed}
	events := make([]Event, config.EventCount)
	instant := config.Start
	const maxInstant = core.Instant(1<<63 - 1)
	for i := range events {
		step := core.Instant(prng.next()%uint64(config.MaxStep)) + 1
		if instant > maxInstant-step {
			return nil, fmt.Errorf("%w: event instant overflow", errInvalidConfig)
		}
		instant += step
		events[i] = Event{
			Sequence: uint64(i) + 1,
			Instant:  instant,
			Kind:     EventKind(prng.next() % eventKindCount),
			Pod:      pods[prng.next()%uint64(len(pods))].ID,
		}
	}
	return events, nil
}

func comparePodID(a, b core.PodID) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

// splitMix64 is the package's fixed PRNG. Its transition and output permutation
// are specified here so event streams do not depend on math/rand versions.
type splitMix64 struct {
	state uint64
}

func (p *splitMix64) next() uint64 {
	p.state += 0x9e3779b97f4a7c15
	z := p.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}
