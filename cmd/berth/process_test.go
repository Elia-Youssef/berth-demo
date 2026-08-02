package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Elia-Youssef/berth-demo/internal/core"
	"github.com/Elia-Youssef/berth-demo/internal/journal"
)

type runningServe struct {
	baseURL string
	cancel  context.CancelFunc
	done    chan int
	stdout  *io.PipeReader
	stderr  *bytes.Buffer
	stopped bool
}

func startRunningServe(t *testing.T, journalPath string) *runningServe {
	return startRunningServeWithUI(t, journalPath, false)
}

func startRunningServeWithUI(t *testing.T, journalPath string, withUI bool) *runningServe {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stdoutReader, stdoutWriter := io.Pipe()
	stderr := &bytes.Buffer{}
	done := make(chan int, 1)
	args := []string{"serve", "--port", "0"}
	if !withUI {
		args = append(args, "--no-ui")
	}
	if journalPath != "" {
		args = append(args, "--journal", journalPath)
	}
	go func() {
		code := runServeWithGracePeriod(ctx, args[1:], stdoutWriter, stderr, 50*time.Millisecond)
		_ = stdoutWriter.Close()
		done <- code
	}()
	line, err := bufio.NewReader(stdoutReader).ReadString('\n')
	if err != nil {
		code := <-done
		cancel()
		t.Fatalf("read startup URL: %v; exit=%d stderr=%q", err, code, stderr.String())
	}
	baseURL := strings.TrimSuffix(line, "\n")
	parsed, err := url.Parse(baseURL)
	if err != nil || parsed.Scheme != "http" || parsed.Hostname() != "127.0.0.1" || parsed.Path != "/" {
		cancel()
		t.Fatalf("invalid startup URL %q: %v", baseURL, err)
	}
	running := &runningServe{baseURL: baseURL, cancel: cancel, done: done, stdout: stdoutReader, stderr: stderr}
	t.Cleanup(func() { running.stop(t) })
	return running
}

func (s *runningServe) stop(t *testing.T) {
	t.Helper()
	if s == nil || s.stopped {
		return
	}
	s.stopped = true
	s.cancel()
	waitContext, cancelWait := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelWait()
	select {
	case code := <-s.done:
		if code != exitOK {
			t.Errorf("serve exit = %d, want 0; stderr=%q", code, s.stderr.String())
		}
	case <-waitContext.Done():
		t.Fatalf("serve did not stop: %v", waitContext.Err())
	}
	remainder, err := io.ReadAll(s.stdout)
	if err != nil {
		t.Errorf("read trailing stdout: %v", err)
	}
	if len(remainder) != 0 {
		t.Errorf("trailing stdout = %q", remainder)
	}
	if s.stderr.Len() != 0 {
		t.Errorf("serve stderr = %q", s.stderr.String())
	}
}

func TestServeShutdownForceClosesStalledRequestBody(t *testing.T) {
	journalPath := filepath.Join(t.TempDir(), "stalled-body.journal")
	running := startRunningServe(t, journalPath)
	parsed, err := url.Parse(running.baseURL)
	if err != nil {
		t.Fatal(err)
	}
	connection, err := net.DialTimeout("tcp4", parsed.Host, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := connection.Close(); err != nil {
			t.Errorf("close stalled connection: %v", err)
		}
	}()
	if _, err := fmt.Fprintf(connection, "POST /api/v1/commands HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Length: 128\r\nExpect: 100-continue\r\n\r\n", parsed.Host); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(connection)
	status, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read 100-continue status: %v", err)
	}
	if status != "HTTP/1.1 100 Continue\r\n" {
		t.Fatalf("interim status = %q", status)
	}
	if line, err := reader.ReadString('\n'); err != nil || line != "\r\n" {
		t.Fatalf("interim header terminator = %q, %v", line, err)
	}

	running.stop(t)
	_ = connection.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := reader.ReadByte(); err == nil {
		t.Fatal("stalled connection remained open after shutdown")
	}
	if err := os.Remove(journalPath); err != nil {
		t.Fatalf("remove released journal: %v", err)
	}
}

func TestServeShutdownCancelsLiveSSE(t *testing.T) {
	journalPath := filepath.Join(t.TempDir(), "live-sse.journal")
	running := startRunningServe(t, journalPath)
	client := &http.Client{Timeout: 5 * time.Second}
	response, err := client.Get(running.baseURL + "api/v1/stream")
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "text/event-stream" {
		closeResponse(response)
		t.Fatalf("SSE response = %d %#v", response.StatusCode, response.Header)
	}
	readInitialStateEvent(t, response.Body, "0")

	running.stop(t)
	_ = response.Body.Close()
	if err := os.Remove(journalPath); err != nil {
		t.Fatalf("remove released journal: %v", err)
	}
}

func TestServeRecoversStateDecoderAndNextSequence(t *testing.T) {
	journalPath := filepath.Join(t.TempDir(), "restart.journal")
	client := &http.Client{Timeout: 5 * time.Second}
	first := startRunningServe(t, journalPath)
	created := requestJSON(t, client, http.MethodPost, first.baseURL+"api/v1/commands", `[
{"at":5,"kind":"pod-add","pod":"pod-a","fleet":"fleet-a","capacity":4,"node":2},
{"at":5,"kind":"allocate","key":"00000000000000000000000000000001","session":"session-a","fleet":"fleet-a","players":["player-a"],"seats":1,"deadline":10}
]`, "application/json", http.StatusOK)
	assertStringField(t, created, "version", "3")
	first.stop(t)

	second := startRunningServe(t, journalPath)
	current := requestJSON(t, client, http.MethodGet, second.baseURL+"api/v1/state", "", "", http.StatusOK)
	assertStringField(t, current, "version", "3")
	historical := requestJSON(t, client, http.MethodGet, second.baseURL+"api/v1/state?at=2", "", "", http.StatusOK)
	assertStringField(t, historical, "version", "2")
	if sessions := arrayField(t, historical, "sessions"); len(sessions) != 0 {
		t.Fatalf("historical sessions = %#v, want none before allocation", sessions)
	}

	regression := requestResponse(t, client, http.MethodPost, second.baseURL+"api/v1/commands", `[{"at":4,"kind":"cordon","pod":"pod-a"}]`, "application/json")
	if regression.StatusCode != http.StatusBadRequest {
		closeResponse(regression)
		t.Fatalf("recovered time regression status = %d", regression.StatusCode)
	}
	closeResponse(regression)

	confirmed := requestJSON(t, client, http.MethodPost, second.baseURL+"api/v1/commands", `[{"at":5,"kind":"confirm","session":"session-a"}]`, "application/json", http.StatusOK)
	assertStringField(t, confirmed, "version", "4")
	if sequence := firstSubmissionField(t, confirmed, "sequence"); sequence != "3" {
		t.Fatalf("recovered next sequence = %#v, want 3", sequence)
	}
	cordoned := requestJSON(t, client, http.MethodPost, second.baseURL+"api/v1/commands", `[{"at":5,"kind":"cordon","pod":"pod-a"}]`, "application/json", http.StatusOK)
	assertStringField(t, cordoned, "version", "5")
	if sequence := firstSubmissionField(t, cordoned, "sequence"); sequence != "4" {
		t.Fatalf("recovered pod sequence = %#v, want 4", sequence)
	}
	second.stop(t)

	var replayOutput bytes.Buffer
	var replayErrors bytes.Buffer
	if code := runContext(context.Background(), []string{"replay", "--journal", journalPath}, &replayOutput, &replayErrors); code != exitOK {
		t.Fatalf("replay exit = %d, stderr=%q", code, replayErrors.String())
	}
	var summary replaySummary
	if err := json.Unmarshal(replayOutput.Bytes(), &summary); err != nil {
		t.Fatal(err)
	}
	if summary.Version != "5" || summary.Frames != 5 || summary.Truncated {
		t.Fatalf("recovered replay summary = %#v", summary)
	}
	if err := os.Remove(journalPath); err != nil {
		t.Fatal(err)
	}
}

func TestServeRepairsOnlyIncompleteTail(t *testing.T) {
	journalPath := filepath.Join(t.TempDir(), "incomplete-tail.journal")
	validBytes := writeSingleFrameJournal(t, journalPath, 0)
	appendFile, err := os.OpenFile(journalPath, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := appendFile.Write([]byte{0, 0}); err != nil {
		_ = appendFile.Close()
		t.Fatal(err)
	}
	if err := appendFile.Close(); err != nil {
		t.Fatal(err)
	}

	var replayOutput bytes.Buffer
	var replayErrors bytes.Buffer
	if code := runContext(context.Background(), []string{"replay", "--journal", journalPath}, &replayOutput, &replayErrors); code != exitOK {
		t.Fatalf("offline truncated replay exit = %d, stderr=%q", code, replayErrors.String())
	}
	var summary replaySummary
	if err := json.Unmarshal(replayOutput.Bytes(), &summary); err != nil {
		t.Fatal(err)
	}
	if !summary.Truncated {
		t.Fatalf("offline replay summary = %#v, want truncated", summary)
	}
	beforeServe, err := os.Stat(journalPath)
	if err != nil {
		t.Fatal(err)
	}
	if beforeServe.Size() != validBytes+2 {
		t.Fatalf("offline replay modified tail: size=%d", beforeServe.Size())
	}

	running := startRunningServe(t, journalPath)
	state := requestJSON(t, &http.Client{Timeout: 5 * time.Second}, http.MethodGet, running.baseURL+"api/v1/state", "", "", http.StatusOK)
	assertStringField(t, state, "version", "1")
	running.stop(t)
	afterServe, err := os.Stat(journalPath)
	if err != nil {
		t.Fatal(err)
	}
	if afterServe.Size() != validBytes {
		t.Fatalf("repaired journal size = %d, want %d", afterServe.Size(), validBytes)
	}
}

func TestServeFailsClosedOnCorruptionAndSequenceExhaustion(t *testing.T) {
	t.Run("complete corruption", func(t *testing.T) {
		journalPath := filepath.Join(t.TempDir(), "corrupt.journal")
		writeSingleFrameJournal(t, journalPath, 0)
		corrupt, err := os.ReadFile(journalPath)
		if err != nil {
			t.Fatal(err)
		}
		corrupt[len(corrupt)-1] ^= 0xff
		if err := os.WriteFile(journalPath, corrupt, 0o600); err != nil {
			t.Fatal(err)
		}
		assertServeStartupFailureLeavesBytes(t, journalPath, corrupt)
	})

	t.Run("maximum sequence", func(t *testing.T) {
		journalPath := filepath.Join(t.TempDir(), "max-sequence.journal")
		writeSingleFrameJournal(t, journalPath, math.MaxUint64)
		original, err := os.ReadFile(journalPath)
		if err != nil {
			t.Fatal(err)
		}
		assertServeStartupFailureLeavesBytes(t, journalPath, original)
	})
}

func TestTemporaryJournalRemovedAfterListenerStartupFailure(t *testing.T) {
	temporaryRoot := t.TempDir()
	t.Setenv("TMP", temporaryRoot)
	t.Setenv("TEMP", temporaryRoot)
	t.Setenv("TMPDIR", temporaryRoot)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := listener.Close(); err != nil {
			t.Errorf("close collision listener: %v", err)
		}
	}()
	port := listener.Addr().(*net.TCPAddr).Port
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runContext(context.Background(), []string{"serve", "--port", fmt.Sprint(port), "--no-ui"}, &stdout, &stderr)
	if code != exitRuntime {
		t.Fatalf("listener collision exit = %d, want %d", code, exitRuntime)
	}
	entries, err := os.ReadDir(temporaryRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("temporary startup files remain: %#v", entries)
	}
}

func writeSingleFrameJournal(t *testing.T, path string, sequence uint64) int64 {
	t.Helper()
	file, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	appender, err := journal.NewAppender(file, 0)
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	command := core.PodAdd{Pod: 0, PodName: "pod-a", Fleet: 0, FleetName: "fleet-a", Capacity: 2}
	next, outcome, _, err := (&core.State{}).Apply(command)
	if err != nil || next.Version() != 1 {
		_ = file.Close()
		t.Fatalf("prepare frame: state=%#v err=%v", next, err)
	}
	if err := appender.Append(journal.Frame{Seq: sequence, Command: command, Outcome: outcome}); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

func assertServeStartupFailureLeavesBytes(t *testing.T, journalPath string, want []byte) {
	t.Helper()
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	code := runContext(context.Background(), []string{"serve", "--port", "0", "--journal", journalPath, "--no-ui"}, &stdout, &stderr)
	if code != exitRuntime {
		t.Fatalf("serve startup exit = %d, want %d; stdout=%q stderr=%q", code, exitRuntime, stdout.String(), stderr.String())
	}
	got, err := os.ReadFile(journalPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("startup failure modified journal: got %d bytes, want %d", len(got), len(want))
	}
}

func firstSubmissionField(t *testing.T, response map[string]any, field string) any {
	t.Helper()
	groups := arrayField(t, response, "results")
	if len(groups) != 1 {
		t.Fatalf("result groups = %#v", groups)
	}
	group, ok := groups[0].(map[string]any)
	if !ok {
		t.Fatalf("result group = %#v", groups[0])
	}
	submissions := arrayField(t, group, "submissions")
	if len(submissions) != 1 {
		t.Fatalf("submissions = %#v", submissions)
	}
	submission, ok := submissions[0].(map[string]any)
	if !ok {
		t.Fatalf("submission = %#v", submissions[0])
	}
	return submission[field]
}
