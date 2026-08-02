package verify

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/Elia-Youssef/berth-demo/internal/core"
)

func TestRunNaiveControlReportsPinnedDoubleIssue(t *testing.T) {
	scenario, err := os.ReadFile(filepath.Join("..", "..", CanonicalScenarioPath))
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(filepath.Join(t.TempDir(), "naive.journal"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	checkClose(t, file)

	store := &countingJournal{File: file}
	err = RunNaiveControl(context.Background(), scenario, store)
	var issue *DoubleIssueError
	if !errors.As(err, &issue) {
		t.Fatalf("RunNaiveControl error = %v, want DoubleIssueError", err)
	}
	if issue.Seq != naiveSecondWindowSequence || issue.Pod != 0 || issue.Capacity != 30 || issue.Issued != 32 || !slices.Equal(issue.Sessions, []core.SessionID{0, 1}) {
		t.Fatalf("DoubleIssueError = %#v", issue)
	}
	if store.reads == 0 {
		t.Fatal("naive control did not read the journal for replay verification")
	}
}

type countingJournal struct {
	*os.File
	reads int
}

func (j *countingJournal) Read(buffer []byte) (int, error) {
	j.reads++
	return j.File.Read(buffer)
}

func TestRunNaiveControlRequiresScenarioInventory(t *testing.T) {
	file, err := os.OpenFile(filepath.Join(t.TempDir(), "naive.journal"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	checkClose(t, file)
	if err := RunNaiveControl(context.Background(), []byte("{\"at\":0,\"kind\":\"tick\"}\n"), file); err == nil {
		t.Fatal("naive control accepted a scenario without pod inventory")
	}
}

func TestDoubleIssueErrorIsDeterministic(t *testing.T) {
	err := (&DoubleIssueError{Seq: 6, Pod: 0, Capacity: 30, Issued: 32, Sessions: []core.SessionID{0, 1}}).Error()
	if err != "double issue at sequence 6: pod 0 capacity 30, issued 32, sessions [0 1]" {
		t.Fatalf("Error() = %q", err)
	}
}
