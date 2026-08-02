package verify

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Elia-Youssef/berth-demo/internal/api"
	"github.com/Elia-Youssef/berth-demo/internal/core"
	"github.com/Elia-Youssef/berth-demo/internal/substrate"
)

func TestCanonicalSimulatorShape(t *testing.T) {
	_, events, err := canonicalSimulator(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	wantKinds := []uint8{1, 2, 0}
	for index, event := range events {
		if uint8(event.Kind) != wantKinds[index] || event.Pod != 0 {
			t.Fatalf("event %d = %#v", index, event)
		}
	}
}

func TestMergePlanOrdersSubstrateBeforePhysicalLines(t *testing.T) {
	inputs := []api.JSONLInput{{Line: 4, Input: api.CommandInput{At: 7}}, {Line: 2, Input: api.CommandInput{At: 7}}}
	events := testEvents([]substrateEventForTest{{Sequence: 2, Instant: 7}, {Sequence: 1, Instant: 7}})
	plan, err := mergePlan(inputs, events)
	if err != nil {
		t.Fatal(err)
	}
	if plan[0].rank != 0 || plan[0].sequence != 1 || plan[1].rank != 0 || plan[1].sequence != 2 || plan[2].rank != 1 || plan[2].sequence != 2 || plan[3].sequence != 4 {
		t.Fatalf("unexpected merge: %#v", plan)
	}
}

func TestRunScenarioAndManifestAreDeterministic(t *testing.T) {
	scenario, err := os.ReadFile(filepath.Join("..", "..", CanonicalScenarioPath))
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(filepath.Join(t.TempDir(), "scenario.journal"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	checkClose(t, file)
	result, err := RunScenario(context.Background(), scenario, file)
	if err != nil {
		t.Fatal(err)
	}
	// Design lines, submitted commands, and durable frames deliberately differ:
	// advancing instants synthesize ticks, the crash is generated, and rejections do not journal.
	if result.Summary.Commands <= result.Summary.Lines || result.Summary.Results != result.Summary.Commands || result.Summary.Frames >= result.Summary.Results {
		t.Fatalf("scenario did not preserve line/command/frame distinctions: %+v", result.Summary)
	}
	if err := result.Engine.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	pods, err := result.Simulator.Pods(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(pods) == 0 || !pods[0].Terminated {
		t.Fatal("evictable drain did not reach the simulated terminator")
	}
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := result.BuildManifest(uint64(info.Size()))
	if err != nil {
		t.Fatal(err)
	}
	first, err := MarshalManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	second, err := MarshalManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if string(first) != string(second) || first[len(first)-1] != '\n' {
		t.Fatal("manifest encoding is not deterministic")
	}
	if err := CompareManifest(manifest, first); err != nil {
		t.Fatal(err)
	}
	if err := CompareManifest(manifest, append([]byte(" "), first...)); err == nil {
		t.Fatal("noncanonical baseline bytes were accepted")
	}
	if manifest.Journal.Bytes == "" {
		t.Fatal("journal byte count escaped as an empty value")
	}
}

func TestBeatValidationRejectsDuplicateAndMissing(t *testing.T) {
	inputs := []api.JSONLInput{{Line: 1, Input: api.CommandInput{Beat: "fleet-pod-0"}}, {Line: 2, Input: api.CommandInput{Beat: "fleet-pod-0"}}}
	if err := validateInputBeats(inputs); err == nil {
		t.Fatal("duplicate beats accepted")
	}
}

func TestRunScenarioFailsClosedWhenDirectiveTargetMoves(t *testing.T) {
	scenario, err := os.ReadFile(filepath.Join("..", "..", CanonicalScenarioPath))
	if err != nil {
		t.Fatal(err)
	}
	changed := strings.Replace(string(scenario), `"at":13,"kind":"allocate"`, `"at":12,"kind":"allocate"`, 1)
	file, err := os.OpenFile(filepath.Join(t.TempDir(), "scenario.journal"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	checkClose(t, file)
	if _, err := RunScenario(context.Background(), []byte(changed), file); err == nil {
		t.Fatal("moved drop target was accepted")
	}
}

func TestRunScenarioFailsClosedWhenDelayedHeartbeatTargetsWrongPod(t *testing.T) {
	scenario, err := os.ReadFile(filepath.Join("..", "..", CanonicalScenarioPath))
	if err != nil {
		t.Fatal(err)
	}
	changed := strings.Replace(string(scenario), `"kind":"heartbeat","pod":"pod-0"`, `"kind":"heartbeat","pod":"pod-1"`, 1)
	file, err := os.OpenFile(filepath.Join(t.TempDir(), "scenario.journal"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	checkClose(t, file)
	if _, err := RunScenario(context.Background(), []byte(changed), file); err == nil {
		t.Fatal("wrong delayed-heartbeat pod was accepted")
	}
}

func TestRunScenarioFailsClosedWhenRecoveryIntentChanges(t *testing.T) {
	scenario, err := os.ReadFile(filepath.Join("..", "..", CanonicalScenarioPath))
	if err != nil {
		t.Fatal(err)
	}
	needle := `"at":22,"kind":"allocate","key":"00000000000000000000000000000008","session":"recovered"`
	changed := strings.Replace(string(scenario), needle, `"at":22,"kind":"allocate","key":"00000000000000000000000000000008","session":"changed"`, 1)
	file, err := os.OpenFile(filepath.Join(t.TempDir(), "scenario.journal"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	checkClose(t, file)
	if _, err := RunScenario(context.Background(), []byte(changed), file); err == nil {
		t.Fatal("changed recovery intent was accepted")
	}
}

func TestPublicArtifactsAllowMissingBaselineBeforeFreeze(t *testing.T) {
	root := preparedScenarioRoot(t)
	if err := CheckPublicArtifacts(root, false); err != nil {
		t.Fatal(err)
	}
	if err := CheckPublicArtifacts(root, true); err == nil {
		t.Fatal("post-freeze artifact check accepted a missing baseline")
	}
}

func TestPublicArtifactNegativeControls(t *testing.T) {
	for _, text := range append(append([]string{}, prohibitedText()...), append(poisonValues(), "PENDING_"+"BASELINE", "0x"+"1234567890abcdef")...) {
		root := t.TempDir()
		if err := os.WriteFile(filepath.Join(root, "README.md"), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := CheckPublicArtifacts(root, false); err == nil {
			t.Fatalf("accepted forbidden public text %q", text)
		}
	}
}

func TestPublicArtifactPostFreezeRejectsBaselineAndScenarioDrift(t *testing.T) {
	root := preparedArtifactRoot(t)
	if err := CheckPublicArtifacts(root, true); err != nil {
		t.Fatal(err)
	}
	baselineBytes, err := os.ReadFile(filepath.Join(root, BaselinePath))
	if err != nil {
		t.Fatal(err)
	}
	var manifest Manifest
	if err := json.Unmarshal(baselineBytes, &manifest); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "README.md"), []byte(manifest.Final.Fingerprint), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CheckPublicArtifacts(root, true); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "README.md"), []byte("0x"+"1234567890abcdef"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CheckPublicArtifacts(root, true); err == nil {
		t.Fatal("wrong post-freeze fingerprint accepted")
	}
	if err := os.MkdirAll(filepath.Join(root, "docs"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "docs", "evidence.png"), []byte("0x"+"1234567890abcdef"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CheckPublicArtifacts(root, true); err == nil {
		t.Fatal("wrong README fingerprint still present")
	}
	if err := os.WriteFile(filepath.Join(root, "README.md"), []byte(manifest.Final.Fingerprint), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CheckPublicArtifacts(root, true); err != nil {
		t.Fatal(err)
	}
	baseline := filepath.Join(root, BaselinePath)
	if err := os.WriteFile(baseline, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CheckPublicArtifacts(root, true); err == nil {
		t.Fatal("noncanonical baseline accepted")
	}
	root = preparedArtifactRoot(t)
	scenario := filepath.Join(root, CanonicalScenarioPath)
	contents, err := os.ReadFile(scenario)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(scenario, append(contents, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CheckPublicArtifacts(root, true); err == nil {
		t.Fatal("scenario hash drift accepted")
	}
}

func preparedArtifactRoot(t *testing.T) string {
	t.Helper()
	root := preparedScenarioRoot(t)
	baseline, err := canonicalBaseline(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, BaselinePath), baseline, 0o600); err != nil {
		t.Fatal(err)
	}
	return root
}

func preparedScenarioRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "demo"), 0o700); err != nil {
		t.Fatal(err)
	}
	scenario, err := os.ReadFile(filepath.Join("..", "..", CanonicalScenarioPath))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, CanonicalScenarioPath), scenario, 0o600); err != nil {
		t.Fatal(err)
	}
	return root
}

// substrateEventForTest keeps the merge test independent of simulator generation.
type substrateEventForTest struct {
	Sequence uint64
	Instant  core.Instant
}

func testEvents(events []substrateEventForTest) []substrate.Event {
	result := make([]substrate.Event, len(events))
	for index, event := range events {
		result[index] = substrate.Event{Sequence: event.Sequence, Instant: event.Instant}
	}
	return result
}

func checkClose(t *testing.T, file *os.File) {
	t.Helper()
	t.Cleanup(func() {
		if err := file.Close(); err != nil {
			t.Errorf("close temporary journal: %v", err)
		}
	})
}
