package engine

import (
	"context"
	"os"
	"testing"

	"github.com/Elia-Youssef/berth-demo/internal/core"
)

func BenchmarkFencedCommit(b *testing.B) {
	file, err := os.CreateTemp(b.TempDir(), "engine-*.journal")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := file.Close(); err != nil {
			b.Errorf("close journal: %v", err)
		}
	})
	config := testConfig(file, successfulTerminator())
	config.ReorderWindow = ^uint64(0)
	engine, err := NewFenced(config)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := engine.Shutdown(context.Background()); err != nil {
			b.Errorf("shutdown: %v", err)
		}
	})
	b.ReportAllocs()
	var sequence uint64
	for b.Loop() {
		_, err := engine.Submit(context.Background(), []Submission{{Seq: sequence, Cmd: core.Tick{Now: core.Instant(sequence)}}})
		if err != nil {
			b.Fatal(err)
		}
		sequence++
	}
}
