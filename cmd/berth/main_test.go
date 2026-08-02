package main

import (
	"bytes"
	"context"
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
		{name: "demo unavailable", args: []string{"demo"}, wantCode: exitFeatureUnavailable, wantStderr: "unavailable"},
		{name: "verify unavailable", args: []string{"verify"}, wantCode: exitFeatureUnavailable, wantStderr: "unavailable"},
		{name: "demo remains unavailable with options", args: []string{"demo", "--unknown"}, wantCode: exitFeatureUnavailable, wantStderr: "unavailable"},
		{name: "serve help", args: []string{"serve", "--help"}, wantCode: exitOK, wantStdout: "usage: berth serve"},
		{name: "naive unavailable", args: []string{"serve", "--no-ui", "--engine", "naive"}, wantCode: exitFeatureUnavailable, wantStderr: "naive engine"},
		{name: "unknown engine", args: []string{"serve", "--no-ui", "--engine", "other"}, wantCode: exitUsage, wantStderr: "unknown engine"},
		{name: "invalid port", args: []string{"serve", "--no-ui", "--port", "65536"}, wantCode: exitUsage, wantStderr: "port must"},
		{name: "open conflicts", args: []string{"serve", "--no-ui", "--open"}, wantCode: exitUsage, wantStderr: "cannot be combined"},
		{name: "serve journal repeated", args: []string{"serve", "--no-ui", "--journal", "one", "--journal", "two"}, wantCode: exitUsage, wantStderr: "--journal"},
		{name: "serve journal explicitly empty", args: []string{"serve", "--no-ui", "--journal="}, wantCode: exitUsage, wantStderr: "--journal"},
		{name: "autoplay unavailable", args: []string{"serve", "--no-ui", "--no-autoplay"}, wantCode: exitFeatureUnavailable, wantStderr: "autoplay"},
		{name: "replay needs journal", args: []string{"replay"}, wantCode: exitUsage, wantStderr: "--journal"},
		{name: "scenario replay unavailable", args: []string{"replay", "--scenario", "scenario.jsonl"}, wantCode: exitFeatureUnavailable, wantStderr: "scenario replay"},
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
