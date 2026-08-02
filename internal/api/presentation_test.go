package api

import (
	"encoding/json"
	"testing"

	"github.com/Elia-Youssef/berth-demo/internal/core"
)

func TestStatePresentationUsesServerAccounting(t *testing.T) {
	state := &core.State{}
	state = applyPresentationCommand(t, state, core.PodAdd{
		Pod:       core.PodID(0),
		PodName:   "pod-0",
		Fleet:     core.FleetID(0),
		FleetName: "fleet-0",
		Capacity:  4,
	})
	state = applyPresentationCommand(t, state, core.Allocate{
		Key:         core.IdempotencyKey{1},
		Session:     core.SessionID(0),
		SessionName: "party-0",
		Fleet:       core.FleetID(0),
		Seats:       2,
		Players:     []core.PlayerID{0, 1},
		PlayerNames: []string{"player-0", "player-1"},
		Deadline:    10,
	})

	envelope, err := makeStateEnvelope(state)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := envelope.Presentation.CapacityLine, "4 = 2 FREE + 2 RSV + 0 OCC + 0 HELD + 0 DRAIN | BALANCED"; got != want {
		t.Fatalf("capacity line = %q, want %q", got, want)
	}
	if got := envelope.Presentation.ReconciliationLine; got != "RECONCILED" {
		t.Fatalf("reconciliation line = %q, want RECONCILED", got)
	}

	encoded, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		Presentation struct {
			CapacityLine       string `json:"capacity_line"`
			ReconciliationLine string `json:"reconciliation_line"`
		} `json:"presentation"`
	}
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Presentation.CapacityLine != envelope.Presentation.CapacityLine ||
		decoded.Presentation.ReconciliationLine != envelope.Presentation.ReconciliationLine {
		t.Fatalf("JSON presentation = %#v, want %#v", decoded.Presentation, envelope.Presentation)
	}
}

func TestEmptyStatePresentationIsExplicit(t *testing.T) {
	envelope, err := makeStateEnvelope(&core.State{})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := envelope.Presentation.CapacityLine, "0 = 0 FREE + 0 RSV + 0 OCC + 0 HELD + 0 DRAIN | BALANCED"; got != want {
		t.Fatalf("capacity line = %q, want %q", got, want)
	}
	if got := envelope.Presentation.ReconciliationLine; got != "RECONCILED" {
		t.Fatalf("reconciliation line = %q, want RECONCILED", got)
	}
}

func TestStatePresentationUsesHistoryDivergenceAfterItsRetainedVersion(t *testing.T) {
	state := &core.State{}
	state = applyPresentationCommand(t, state, core.PodAdd{
		Pod: 0, PodName: "pod-0", Fleet: 0, FleetName: "fleet-0", Capacity: 4,
	})
	before := state
	state = applyPresentationCommand(t, state, core.Allocate{
		Key:         core.IdempotencyKey{1},
		Session:     0,
		SessionName: "party-0",
		Fleet:       0,
		Seats:       2,
		Players:     []core.PlayerID{0, 1},
		PlayerNames: []string{"player-0", "player-1"},
		Deadline:    10,
	})
	divergence := &HistoryDivergence{Version: state.Version(), Sequence: 6, Capacity: 4, Issued: 5}

	ordinary, err := makeStateEnvelopeWithHistoryDivergence(before, divergence)
	if err != nil {
		t.Fatal(err)
	}
	if ordinary.Presentation.ReconciliationLine != "RECONCILED" {
		t.Fatalf("ordinary reconciliation = %q", ordinary.Presentation.ReconciliationLine)
	}

	evidence, err := makeStateEnvelopeWithHistoryDivergence(state, divergence)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := evidence.Presentation.CapacityLine, "4 = 2 FREE + 2 RSV + 0 OCC + 0 HELD + 0 DRAIN | BALANCED"; got != want {
		t.Fatalf("capacity line = %q, want %q", got, want)
	}
	if got, want := evidence.Presentation.ReconciliationLine, "DIVERGED at seq 6 — 5 seats issued against capacity 4"; got != want {
		t.Fatalf("reconciliation line = %q, want %q", got, want)
	}
}

func applyPresentationCommand(t *testing.T, state *core.State, command core.Command) *core.State {
	t.Helper()
	next, _, _, err := state.Apply(command)
	if err != nil {
		t.Fatalf("apply %s: %v", command.Kind(), err)
	}
	return next
}
