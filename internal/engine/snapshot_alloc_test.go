//go:build !race

package engine

import "testing"

func TestSnapshotReadDoesNotAllocate(t *testing.T) {
	engine, err := NewFenced(testConfig(openTestJournal(t), successfulTerminator()))
	if err != nil {
		t.Fatal(err)
	}
	defer shutdownEngine(t, engine)
	if allocations := testing.AllocsPerRun(1000, func() {
		_ = engine.Snapshot()
	}); allocations != 0 {
		t.Fatalf("Snapshot allocated %v times per read, want exactly zero", allocations)
	}
}
