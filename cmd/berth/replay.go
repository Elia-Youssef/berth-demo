package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/Elia-Youssef/berth-demo/internal/journal"
)

const replayUsage = "usage: berth replay (--journal PATH | --scenario PATH)\n"

type replaySummary struct {
	Version     string `json:"version"`
	Fingerprint string `json:"fingerprint"`
	Frames      int    `json:"frames"`
	Truncated   bool   `json:"truncated"`
}

type singlePathValue struct {
	value string
	count int
}

func (v *singlePathValue) String() string {
	return v.value
}

func (v *singlePathValue) Set(value string) error {
	v.value = value
	v.count++
	return nil
}

func runReplay(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("replay", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var journalPath singlePathValue
	var scenarioPath singlePathValue
	flags.Var(&journalPath, "journal", "journal path")
	flags.Var(&scenarioPath, "scenario", "scenario path")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, replayUsage)
			return exitOK
		}
		_, _ = fmt.Fprintln(stderr, err)
		_, _ = io.WriteString(stderr, replayUsage)
		return exitUsage
	}
	if flags.NArg() != 0 || journalPath.count > 1 || scenarioPath.count > 1 || (journalPath.count != 0 && scenarioPath.count != 0) {
		_, _ = io.WriteString(stderr, replayUsage)
		return exitUsage
	}
	if journalPath.count == 1 && journalPath.value == "" || scenarioPath.count == 1 && scenarioPath.value == "" {
		_, _ = io.WriteString(stderr, replayUsage)
		return exitUsage
	}
	if scenarioPath.count == 1 {
		return runScenarioReplay(ctx, scenarioPath.value, stdout, stderr)
	}
	if journalPath.count != 1 {
		_, _ = io.WriteString(stderr, replayUsage)
		return exitUsage
	}

	file, err := os.Open(filepath.Clean(journalPath.value))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "open journal: %v\n", err)
		return exitRuntime
	}
	state, result, recoverErr := journal.Recover(file)
	closeErr := file.Close()
	if recoverErr != nil {
		_, _ = fmt.Fprintf(stderr, "replay journal: %v\n", recoverErr)
		return exitRuntime
	}
	if closeErr != nil {
		_, _ = fmt.Fprintf(stderr, "close journal: %v\n", closeErr)
		return exitRuntime
	}

	summary := replaySummary{
		Version:     fmt.Sprintf("%d", state.Version()),
		Fingerprint: fmt.Sprintf("0x%016x", state.Fingerprint()),
		Frames:      len(result.Frames),
		Truncated:   result.Truncated,
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(summary); err != nil {
		_, _ = fmt.Fprintf(stderr, "write replay summary: %v\n", err)
		return exitRuntime
	}
	return exitOK
}

func runScenarioReplay(ctx context.Context, path string, stdout, stderr io.Writer) int {
	execution, err := runScenario(ctx, path)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return exitRuntime
	}
	if _, err := execution.shutdownAndMeasure(); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return exitRuntime
	}
	if err := json.NewEncoder(stdout).Encode(execution.run.Summary); err != nil {
		_, _ = fmt.Fprintf(stderr, "write replay summary: %v\n", err)
		return exitRuntime
	}
	return exitOK
}
