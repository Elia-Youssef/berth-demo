package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/Elia-Youssef/berth-demo/internal/verify"
)

type scenarioExecution struct {
	run     *verify.RunResult
	journal *ownedJournal
}

func runScenario(ctx context.Context, path string) (*scenarioExecution, error) {
	cleaned := filepath.Clean(path)
	scenario, err := os.ReadFile(cleaned)
	if err != nil {
		return nil, fmt.Errorf("read scenario: %w", err)
	}
	owned, err := openServeJournal("")
	if err != nil {
		return nil, fmt.Errorf("open temporary journal: %w", err)
	}
	run, err := verify.RunScenario(ctx, scenario, owned.file)
	if err != nil {
		if releaseErr := owned.release(); releaseErr != nil {
			return nil, fmt.Errorf("run scenario: %w; clean up journal: %v", err, releaseErr)
		}
		return nil, fmt.Errorf("run scenario: %w", err)
	}
	return &scenarioExecution{run: run, journal: owned}, nil
}

func (execution *scenarioExecution) shutdownAndMeasure() (uint64, error) {
	if execution == nil || execution.run == nil || execution.run.Engine == nil || execution.journal == nil || execution.journal.file == nil {
		return 0, fmt.Errorf("invalid scenario execution")
	}
	if err := execution.run.Engine.Shutdown(context.Background()); err != nil {
		_ = execution.journal.release()
		return 0, fmt.Errorf("shut down scenario engine: %w", err)
	}
	info, err := execution.journal.file.Stat()
	if err != nil {
		_ = execution.journal.release()
		return 0, fmt.Errorf("measure scenario journal: %w", err)
	}
	if info.Size() < 0 {
		_ = execution.journal.release()
		return 0, fmt.Errorf("measure scenario journal: negative size")
	}
	if err := execution.journal.release(); err != nil {
		return 0, fmt.Errorf("release scenario journal: %w", err)
	}
	return uint64(info.Size()), nil
}
