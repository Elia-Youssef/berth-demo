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

func TestDemoLifecycleServesRetainedScenarioAndCleansJournal(t *testing.T) {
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
			t.Errorf("demo did not stop: %v", wait.Err())
		}
	})
	go func() {
		code := runDemoWithGracePeriodAndOpener(ctx, []string{"--port", "0", "--no-autoplay"}, writer, &stderr, 50*time.Millisecond, func(string) error { return nil })
		_ = writer.Close()
		done <- code
	}()

	output := bufio.NewReader(reader)
	summaryLine, err := output.ReadString('\n')
	if err != nil {
		t.Fatalf("read demo summary: %v", err)
	}
	if strings.Contains(summaryLine, "\n\n") {
		t.Fatalf("demo summary is not one compact line: %q", summaryLine)
	}
	var summary struct {
		Lines       int    `json:"lines"`
		Version     string `json:"version"`
		Fingerprint string `json:"fingerprint"`
	}
	if err := json.Unmarshal([]byte(summaryLine), &summary); err != nil {
		t.Fatalf("decode demo summary: %v", err)
	}
	if summary.Lines == 0 || summary.Version == "" || summary.Fingerprint == "" {
		t.Fatalf("demo summary = %#v", summary)
	}

	startupLine, err := output.ReadString('\n')
	if err != nil {
		t.Fatalf("read demo URL: %v", err)
	}
	startupURL := strings.TrimSpace(startupLine)
	parsed, err := url.Parse(startupURL)
	if err != nil || parsed.Scheme != "http" || parsed.Hostname() != "127.0.0.1" || parsed.Path != "/" || parsed.RawQuery != "autoplay=0" {
		t.Fatalf("demo URL = %q: %v", startupURL, err)
	}
	baseURL := "http://" + parsed.Host + "/"
	client := &http.Client{Timeout: 5 * time.Second}
	state := demoJSON(t, client, baseURL+"api/v1/state")
	if state["version"] != summary.Version {
		t.Fatalf("retained state version = %#v, want %q", state["version"], summary.Version)
	}
	journal := demoJSON(t, client, baseURL+"api/v1/journal")
	records, ok := journal["records"].([]any)
	if !ok || len(records) == 0 {
		t.Fatalf("retained journal records = %#v", journal["records"])
	}

	cancel()
	wait, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	select {
	case code := <-done:
		finished = true
		if code != exitOK {
			t.Fatalf("demo exit = %d, stderr=%q", code, stderr.String())
		}
	case <-wait.Done():
		t.Fatalf("demo did not stop: %v", wait.Err())
	}
	entries, err := os.ReadDir(temporaryRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("temporary demo journal remains: %#v", entries)
	}
}

func demoJSON(t *testing.T, client *http.Client, target string) map[string]any {
	t.Helper()
	response, err := client.Get(target)
	if err != nil {
		t.Fatalf("GET %s: %v", target, err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status = %d", target, response.StatusCode)
	}
	var result map[string]any
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		t.Fatalf("decode %s: %v", target, err)
	}
	return result
}
