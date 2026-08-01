package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	tests := []struct {
		name       string
		args       []string
		wantCode   int
		wantStdout string
		wantStderr string
	}{
		{name: "missing command", wantCode: exitUsage, wantStderr: usage},
		{name: "help", args: []string{"--help"}, wantCode: exitOK, wantStdout: usage},
		{name: "unknown command", args: []string{"unknown"}, wantCode: exitUsage, wantStderr: "unknown command"},
		{name: "demo stub", args: []string{"demo"}, wantCode: exitNotImplemented, wantStderr: "not implemented"},
		{name: "serve stub", args: []string{"serve"}, wantCode: exitNotImplemented, wantStderr: "not implemented"},
		{name: "replay stub", args: []string{"replay"}, wantCode: exitNotImplemented, wantStderr: "not implemented"},
		{name: "verify stub", args: []string{"verify"}, wantCode: exitNotImplemented, wantStderr: "not implemented"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var stdout bytes.Buffer
			var stderr bytes.Buffer

			if got := run(test.args, &stdout, &stderr); got != test.wantCode {
				t.Fatalf("run() exit code = %d, want %d", got, test.wantCode)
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
