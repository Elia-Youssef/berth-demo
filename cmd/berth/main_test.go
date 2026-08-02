package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunDispatch(t *testing.T) {
	tests := []struct {
		name       string
		args       []string
		wantCode   int
		wantStdout string
		wantStderr string
	}{
		{name: "missing command", wantCode: exitUsage, wantStderr: "usage: berth"},
		{name: "help", args: []string{"--help"}, wantCode: exitOK, wantStdout: "demo|serve|replay|verify"},
		{name: "unknown command", args: []string{"unknown"}, wantCode: exitUsage, wantStderr: "unknown command"},
		{name: "demo help", args: []string{"demo", "--help"}, wantCode: exitOK, wantStdout: "usage: berth demo"},
		{name: "verify help", args: []string{"verify", "--help"}, wantCode: exitOK, wantStdout: "usage: berth verify"},
		{name: "demo unknown option", args: []string{"demo", "--unknown"}, wantCode: exitUsage, wantStderr: "usage: berth demo"},
		{name: "serve help", args: []string{"serve", "--help"}, wantCode: exitOK, wantStdout: "usage: berth serve"},
		{name: "naive unavailable", args: []string{"serve", "--no-ui", "--engine", "naive"}, wantCode: exitFeatureUnavailable, wantStderr: "naive engine"},
		{name: "unknown engine", args: []string{"serve", "--no-ui", "--engine", "other"}, wantCode: exitUsage, wantStderr: "unknown engine"},
		{name: "invalid port", args: []string{"serve", "--no-ui", "--port", "65536"}, wantCode: exitUsage, wantStderr: "port must"},
		{name: "open conflicts", args: []string{"serve", "--no-ui", "--open"}, wantCode: exitUsage, wantStderr: "cannot be combined"},
		{name: "serve journal repeated", args: []string{"serve", "--no-ui", "--journal", "one", "--journal", "two"}, wantCode: exitUsage, wantStderr: "--journal"},
		{name: "serve journal explicitly empty", args: []string{"serve", "--no-ui", "--journal="}, wantCode: exitUsage, wantStderr: "--journal"},
		{name: "replay needs journal", args: []string{"replay"}, wantCode: exitUsage, wantStderr: "--journal"},
		{name: "scenario replay missing file", args: []string{"replay", "--scenario", "scenario.jsonl"}, wantCode: exitRuntime, wantStderr: "read scenario"},
		{name: "replay journal repeated", args: []string{"replay", "--journal", "one", "--journal", "two"}, wantCode: exitUsage, wantStderr: "--journal"},
		{name: "replay help", args: []string{"replay", "--help"}, wantCode: exitOK, wantStdout: "usage: berth replay"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var stdout bytes.Buffer
			var stderr bytes.Buffer
			gotCode := runContext(context.Background(), test.args, &stdout, &stderr)
			if gotCode != test.wantCode {
				t.Fatalf("runContext() exit code = %d, want %d; stderr=%q", gotCode, test.wantCode, stderr.String())
			}
			if !strings.Contains(stdout.String(), test.wantStdout) {
				t.Errorf("stdout = %q, want substring %q", stdout.String(), test.wantStdout)
			}
			if !strings.Contains(stderr.String(), test.wantStderr) {
				t.Errorf("stderr = %q, want substring %q", stderr.String(), test.wantStderr)
			}
		})
	}
}

func TestConsoleURL(t *testing.T) {
	if got := consoleURL(8080, false); got != "http://127.0.0.1:8080/" {
		t.Fatalf("consoleURL() = %q", got)
	}
	if got := consoleURL(8080, true); got != "http://127.0.0.1:8080/?autoplay=0" {
		t.Fatalf("consoleURL(noAutoplay) = %q", got)
	}
}

func TestServeAcceptsNoAutoplay(t *testing.T) {
	options, code := parseServeOptions([]string{"--no-ui", "--no-autoplay"}, io.Discard, io.Discard)
	if code != exitOK || !options.noAutoplay {
		t.Fatalf("parseServeOptions(--no-autoplay) = %#v, %d", options, code)
	}
}

func TestVerifyCanonicalEmissionPathCheckIsPortable(t *testing.T) {
	withNativeSeparators := filepath.Join("demo", "matchday.jsonl")
	if !isCanonicalScenarioPath(withNativeSeparators) {
		t.Fatalf("canonical path was not accepted: %q", withNativeSeparators)
	}
	if isCanonicalScenarioPath(filepath.Join("demo", "other.jsonl")) {
		t.Fatal("noncanonical scenario was accepted")
	}
}

func TestScenarioReplayWritesCompactSummary(t *testing.T) {
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	path := filepath.Join("..", "..", "demo", "matchday.jsonl")
	if code := runContext(context.Background(), []string{"replay", "--scenario", path}, &stdout, &stderr); code != exitOK {
		t.Fatalf("scenario replay exit = %d, stderr=%q", code, stderr.String())
	}
	if !strings.HasSuffix(stdout.String(), "\n") {
		t.Fatalf("scenario replay is not newline terminated: %q", stdout.String())
	}
	var summary replaySummary
	if err := json.Unmarshal(stdout.Bytes(), &summary); err != nil {
		t.Fatalf("decode compact summary: %v", err)
	}
	if summary.Version == "" || summary.Fingerprint == "" || summary.Frames == 0 {
		t.Fatalf("scenario replay summary = %#v", summary)
	}
}

func TestServeDefaultsToOperationsConsole(t *testing.T) {
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	options, code := parseServeOptions(nil, &stdout, &stderr)
	if code != exitOK {
		t.Fatalf("parseServeOptions() exit code = %d, stderr=%q", code, stderr.String())
	}
	if options.noUI {
		t.Fatal("default serve unexpectedly disables the operations console")
	}
}

func TestRunRejectsInvalidDependencies(t *testing.T) {
	//nolint:staticcheck // This test verifies runContext's documented nil-context guard.
	if got := runContext(nil, nil, &bytes.Buffer{}, &bytes.Buffer{}); got != exitRuntime {
		t.Fatalf("runContext(nil) = %d, want %d", got, exitRuntime)
	}
	if got := runContext(context.Background(), nil, nil, &bytes.Buffer{}); got != exitRuntime {
		t.Fatalf("runContext(nil stdout) = %d, want %d", got, exitRuntime)
	}
}
