package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

func TestVerifyNaiveRunsPinnedNegativeControl(t *testing.T) {
	t.Chdir("../..")
	var stdout, stderr bytes.Buffer
	code := runVerify(context.Background(), []string{"--engine", "naive"}, &stdout, &stderr)
	if code != exitRuntime {
		t.Fatalf("exit = %d, stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
	if stdout.Len() != 0 || !strings.Contains(stderr.String(), "double issue at sequence 6") || !strings.Contains(stderr.String(), "capacity 30, issued 32") {
		t.Fatalf("stdout=%q stderr=%q", stdout.String(), stderr.String())
	}
}

func TestVerifyNaiveRejectsBaselineAndFingerprintModes(t *testing.T) {
	for _, option := range []string{"--emit-baseline", "--print-fingerprint"} {
		var stdout, stderr bytes.Buffer
		_, code := parseVerifyOptions([]string{"--engine", "naive", option}, &stdout, &stderr)
		if code != exitUsage || !strings.Contains(stderr.String(), "cannot be combined") {
			t.Fatalf("option %s: code=%d stdout=%q stderr=%q", option, code, stdout.String(), stderr.String())
		}
	}
}

func TestVerifyNaivePresentationServesFrozenReadOnlyEvidence(t *testing.T) {
	t.Chdir("../..")
	temporaryRoot := t.TempDir()
	t.Setenv("TMP", temporaryRoot)
	t.Setenv("TEMP", temporaryRoot)
	t.Setenv("TMPDIR", temporaryRoot)
	ctx, cancel := context.WithCancel(context.Background())
	reader, writer := io.Pipe()
	var stderr bytes.Buffer
	done := make(chan int, 1)
	finished := false
	t.Cleanup(func() {
		cancel()
		if finished {
			return
		}
		wait, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		select {
		case <-done:
		case <-wait.Done():
			t.Errorf("naive presentation did not stop: %v", wait.Err())
		}
	})
	go func() {
		code := runVerify(ctx, []string{"--engine", "naive", "--present", "--port", "0"}, writer, &stderr)
		_ = writer.Close()
		done <- code
	}()

	startupURL, err := bufio.NewReader(reader).ReadString('\n')
	if err != nil {
		t.Fatalf("read presentation URL: %v", err)
	}
	startupURL = strings.TrimSpace(startupURL)
	parsed, err := url.Parse(startupURL)
	if err != nil || parsed.Scheme != "http" || parsed.Hostname() != "127.0.0.1" || parsed.Path != "/" || parsed.RawQuery != "present=1&autoplay=0" {
		t.Fatalf("presentation URL = %q: %v", startupURL, err)
	}

	client := &http.Client{Timeout: 5 * time.Second}
	stateResponse, err := client.Get("http://" + parsed.Host + "/api/v1/state")
	if err != nil {
		t.Fatal(err)
	}
	var state struct {
		Version      string `json:"version"`
		Fingerprint  string `json:"fingerprint"`
		Presentation struct {
			CapacityLine       string `json:"capacity_line"`
			ReconciliationLine string `json:"reconciliation_line"`
		} `json:"presentation"`
	}
	decodeErr := json.NewDecoder(stateResponse.Body).Decode(&state)
	_ = stateResponse.Body.Close()
	if stateResponse.StatusCode != http.StatusOK || decodeErr != nil {
		t.Fatalf("state response = %d %v", stateResponse.StatusCode, decodeErr)
	}
	if state.Version != "7" || state.Fingerprint == "" {
		t.Fatalf("state = %#v", state)
	}
	if got, want := state.Presentation.CapacityLine, "30 = 14 FREE + 16 RSV + 0 OCC + 0 HELD + 0 DRAIN | BALANCED"; got != want {
		t.Fatalf("capacity line = %q, want %q", got, want)
	}
	if got, want := state.Presentation.ReconciliationLine, "DIVERGED at seq 6 — 32 seats issued against capacity 30"; got != want {
		t.Fatalf("reconciliation line = %q, want %q", got, want)
	}

	replay := requestResponse(t, client, http.MethodPost, "http://"+parsed.Host+"/api/v1/replay", "", "")
	if replay.StatusCode != http.StatusOK {
		closeResponse(replay)
		t.Fatalf("replay status = %d", replay.StatusCode)
	}
	var replayBody map[string]any
	if err := json.NewDecoder(replay.Body).Decode(&replayBody); err != nil {
		closeResponse(replay)
		t.Fatal(err)
	}
	closeResponse(replay)
	if matches, ok := replayBody["matches"].(bool); !ok || matches {
		t.Fatalf("replay matches = %#v, want false", replayBody["matches"])
	}

	command := requestResponse(t, client, http.MethodPost, "http://"+parsed.Host+"/api/v1/commands", `[{"at":0,"kind":"pod-add","pod":"extra","fleet":"extra","capacity":1,"node":1}]`, "application/json")
	var problem struct {
		Code string `json:"code"`
	}
	problemErr := json.NewDecoder(command.Body).Decode(&problem)
	if command.StatusCode != http.StatusServiceUnavailable || command.Header.Get("Content-Type") != "application/problem+json" || problemErr != nil || problem.Code != "engine-unavailable" {
		closeResponse(command)
		t.Fatalf("read-only command response = %d %#v %#v %v", command.StatusCode, command.Header, problem, problemErr)
	}
	closeResponse(command)
	stateAfter := requestJSON(t, client, http.MethodGet, "http://"+parsed.Host+"/api/v1/state", "", "", http.StatusOK)
	if stateAfter["version"] != state.Version || stateAfter["fingerprint"] != state.Fingerprint {
		t.Fatalf("read-only state changed from %#v to %#v", state, stateAfter)
	}

	cancel()
	wait, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	select {
	case code := <-done:
		finished = true
		if code != exitOK {
			t.Fatalf("presentation exit = %d, stderr=%q", code, stderr.String())
		}
	case <-wait.Done():
		t.Fatalf("naive presentation did not stop: %v", wait.Err())
	}
	if trailing, err := io.ReadAll(reader); err != nil || len(trailing) != 0 {
		t.Fatalf("trailing presentation stdout = %q, %v", trailing, err)
	}
	if stderr.Len() != 0 {
		t.Fatalf("presentation stderr = %q", stderr.String())
	}
	entries, err := os.ReadDir(temporaryRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("temporary presentation journals remain: %#v", entries)
	}
}

func TestVerifyPresentationFlagsRequireNaivePresentation(t *testing.T) {
	for _, args := range [][]string{
		{"--present"},
		{"--port", "0"},
		{"--open"},
		{"--engine", "naive", "--port", "0"},
		{"--engine", "naive", "--open"},
	} {
		var stdout, stderr bytes.Buffer
		_, code := parseVerifyOptions(args, &stdout, &stderr)
		if code != exitUsage {
			t.Fatalf("parseVerifyOptions(%q) = %d, want %d", args, code, exitUsage)
		}
	}
	var stdout, stderr bytes.Buffer
	options, code := parseVerifyOptions([]string{"--engine", "naive", "--present", "--port", "0", "--open"}, &stdout, &stderr)
	if code != exitOK || !options.present || !options.open || options.port.value != 0 {
		t.Fatalf("valid naive presentation options = %#v, %d, stderr=%q", options, code, stderr.String())
	}
}
