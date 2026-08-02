package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestServeLifecycle(t *testing.T) {
	journalPath := filepath.Join(t.TempDir(), "lifecycle.journal")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stdoutReader, stdoutWriter := io.Pipe()
	var stderr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		code := runContext(ctx, []string{"serve", "--port", "0", "--journal", journalPath, "--no-ui"}, stdoutWriter, &stderr)
		_ = stdoutWriter.Close()
		done <- code
	}()

	startupURL, err := bufio.NewReader(stdoutReader).ReadString('\n')
	if err != nil {
		code := <-done
		t.Fatalf("read startup URL: %v; exit=%d stderr=%q", err, code, stderr.String())
	}
	startupURL = strings.TrimSuffix(startupURL, "\n")
	parsed, err := url.Parse(startupURL)
	if err != nil {
		t.Fatalf("parse startup URL %q: %v", startupURL, err)
	}
	if parsed.Scheme != "http" || parsed.Hostname() != "127.0.0.1" || parsed.Path != "/" {
		t.Fatalf("startup URL = %q, want literal IPv4 loopback URL", startupURL)
	}

	client := &http.Client{Timeout: 5 * time.Second}
	assertStatus(t, client, http.MethodGet, startupURL+"healthz", "", "", http.StatusOK, "")
	stateZero := requestJSON(t, client, http.MethodGet, startupURL+"api/v1/state", "", "", http.StatusOK)
	assertStringField(t, stateZero, "version", "0")

	problemResponse := requestResponse(t, client, http.MethodGet, startupURL+"healthz/", "", "")
	if problemResponse.StatusCode != http.StatusNotFound {
		closeResponse(problemResponse)
		t.Fatalf("trailing-slash status = %d, want %d", problemResponse.StatusCode, http.StatusNotFound)
	}
	if got := problemResponse.Header.Get("Content-Type"); got != "application/problem+json" {
		closeResponse(problemResponse)
		t.Fatalf("problem Content-Type = %q", got)
	}
	closeResponse(problemResponse)

	assertStatus(t, client, http.MethodPost, startupURL+"api/v1/commands", "{}", "application/json", http.StatusBadRequest, "application/problem+json")
	commands := `[
{"at":0,"kind":"pod-add","pod":"pod-a","fleet":"fleet-a","capacity":10,"node":0},
{"at":0,"kind":"pod-add","pod":"pod-b","fleet":"fleet-a","capacity":10,"node":1},
{"at":0,"kind":"allocate","key":"00000000000000000000000000000001","session":"session-a","fleet":"fleet-a","players":["player-a"],"seats":1,"deadline":10}
]`
	commandResponse := requestJSON(t, client, http.MethodPost, startupURL+"api/v1/commands", commands, "application/json", http.StatusOK)
	assertStringField(t, commandResponse, "version", "3")
	if results := arrayField(t, commandResponse, "results"); len(results) != 3 {
		t.Fatalf("command result groups = %d, want 3", len(results))
	}

	current := requestJSON(t, client, http.MethodGet, startupURL+"api/v1/state", "", "", http.StatusOK)
	assertStringField(t, current, "version", "3")
	historical := requestJSON(t, client, http.MethodGet, startupURL+"api/v1/state?at=0", "", "", http.StatusOK)
	assertStringField(t, historical, "version", "0")

	streamCtx, stopStream := context.WithCancel(context.Background())
	streamRequest, err := http.NewRequestWithContext(streamCtx, http.MethodGet, startupURL+"api/v1/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	streamResponse, err := client.Do(streamRequest)
	if err != nil {
		t.Fatalf("open SSE stream: %v", err)
	}
	if got := streamResponse.Header.Get("Content-Type"); got != "text/event-stream" {
		stopStream()
		closeResponse(streamResponse)
		t.Fatalf("SSE Content-Type = %q", got)
	}
	readInitialStateEvent(t, streamResponse.Body, "3")
	stopStream()
	closeResponse(streamResponse)

	waterfall := requestJSON(t, client, http.MethodGet, startupURL+"api/v1/allocations/session-a", "", "", http.StatusOK)
	candidates := arrayField(t, waterfall, "candidates")
	if len(candidates) != 2 {
		t.Fatalf("waterfall candidates = %d, want 2", len(candidates))
	}
	second, ok := candidates[1].(map[string]any)
	if !ok || second["decided_by"] != "pod_id" {
		t.Fatalf("second candidate = %#v, want pod_id decision", candidates[1])
	}

	journal := requestJSON(t, client, http.MethodGet, startupURL+"api/v1/journal?from=0&to=1", "", "", http.StatusOK)
	if records := arrayField(t, journal, "records"); len(records) != 2 {
		t.Fatalf("journal records = %d, want 2", len(records))
	}
	replay := requestJSON(t, client, http.MethodPost, startupURL+"api/v1/replay", "", "", http.StatusOK)
	if matches, ok := replay["matches"].(bool); !ok || !matches {
		t.Fatalf("replay matches = %#v, want true", replay["matches"])
	}

	cancel()
	waitCtx, stopWaiting := context.WithTimeout(context.Background(), 10*time.Second)
	defer stopWaiting()
	select {
	case code := <-done:
		if code != exitOK {
			t.Fatalf("serve exit = %d, want 0; stderr=%q", code, stderr.String())
		}
	case <-waitCtx.Done():
		t.Fatalf("serve did not shut down: %v", waitCtx.Err())
	}
	remainingStdout, err := io.ReadAll(stdoutReader)
	if err != nil {
		t.Fatalf("read remaining stdout: %v", err)
	}
	if len(remainingStdout) != 0 {
		t.Fatalf("unexpected stdout after URL: %q", remainingStdout)
	}
	if stderr.Len() != 0 {
		t.Fatalf("serve stderr = %q", stderr.String())
	}

	var replayStdout bytes.Buffer
	var replayStderr bytes.Buffer
	if code := runContext(context.Background(), []string{"replay", "--journal", journalPath}, &replayStdout, &replayStderr); code != exitOK {
		t.Fatalf("offline replay exit = %d; stderr=%q", code, replayStderr.String())
	}
	var summary map[string]any
	if err := json.Unmarshal(replayStdout.Bytes(), &summary); err != nil {
		t.Fatalf("decode replay summary: %v", err)
	}
	if len(summary) != 4 || summary["version"] != "3" || summary["truncated"] != false {
		t.Fatalf("replay summary = %#v", summary)
	}
	if err := os.Remove(journalPath); err != nil {
		t.Fatalf("remove released journal: %v", err)
	}
}

func TestOwnedTemporaryJournalRelease(t *testing.T) {
	owned, err := openServeJournal("")
	if err != nil {
		t.Fatal(err)
	}
	path := owned.path
	if err := owned.release(); err != nil {
		t.Fatalf("release temporary journal: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("temporary journal still exists: %v", err)
	}
}

func requestJSON(t *testing.T, client *http.Client, method, target, body, contentType string, wantStatus int) map[string]any {
	t.Helper()
	response := requestResponse(t, client, method, target, body, contentType)
	defer closeResponse(response)
	if response.StatusCode != wantStatus {
		data, _ := io.ReadAll(response.Body)
		t.Fatalf("%s %s status = %d, want %d; body=%s", method, target, response.StatusCode, wantStatus, data)
	}
	var decoded map[string]any
	if err := json.NewDecoder(response.Body).Decode(&decoded); err != nil {
		t.Fatalf("decode %s %s response: %v", method, target, err)
	}
	return decoded
}

func assertStatus(t *testing.T, client *http.Client, method, target, body, contentType string, wantStatus int, wantContentType string) {
	t.Helper()
	response := requestResponse(t, client, method, target, body, contentType)
	defer closeResponse(response)
	if response.StatusCode != wantStatus {
		data, _ := io.ReadAll(response.Body)
		t.Fatalf("%s %s status = %d, want %d; body=%s", method, target, response.StatusCode, wantStatus, data)
	}
	if wantContentType != "" && response.Header.Get("Content-Type") != wantContentType {
		t.Fatalf("Content-Type = %q, want %q", response.Header.Get("Content-Type"), wantContentType)
	}
}

func requestResponse(t *testing.T, client *http.Client, method, target, body, contentType string) *http.Response {
	t.Helper()
	request, err := http.NewRequest(method, target, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if contentType != "" {
		request.Header.Set("Content-Type", contentType)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, target, err)
	}
	return response
}

func readInitialStateEvent(t *testing.T, body io.Reader, wantVersion string) {
	t.Helper()
	reader := bufio.NewReader(body)
	id, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read SSE id: %v", err)
	}
	event, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read SSE event: %v", err)
	}
	data, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read SSE data: %v", err)
	}
	if id != fmt.Sprintf("id: %s\n", wantVersion) || event != "event: state\n" || !strings.HasPrefix(data, "data: ") {
		t.Fatalf("SSE event = %q %q %q", id, event, data)
	}
	var envelope map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(strings.TrimPrefix(data, "data: "))), &envelope); err != nil {
		t.Fatalf("decode SSE data: %v", err)
	}
	assertStringField(t, envelope, "version", wantVersion)
}

func arrayField(t *testing.T, object map[string]any, field string) []any {
	t.Helper()
	value, ok := object[field].([]any)
	if !ok {
		t.Fatalf("%s = %#v, want array", field, object[field])
	}
	return value
}

func assertStringField(t *testing.T, object map[string]any, field, want string) {
	t.Helper()
	if got, ok := object[field].(string); !ok || got != want {
		t.Fatalf("%s = %#v, want %q", field, object[field], want)
	}
}

func closeResponse(response *http.Response) {
	_, _ = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
}
