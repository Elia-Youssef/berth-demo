package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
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
