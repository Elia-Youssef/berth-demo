# Code tour

This tour follows a scenario command from JSONL or HTTP to a durable snapshot, then follows that state outward to the API and console.

## Scenario input

`demo/matchday.jsonl` is the canonical strict JSONL scenario. Each line describes a command and can carry beat and note metadata. `cmd/berth/scenario.go` opens it and creates a temporary journal. `internal/verify/scenario.go` validates canonical beats, merges simulator events, and runs the resulting submission stream.

`internal/api/decode.go` is shared by JSONL and HTTP. `DecodeJSONLInputs` parses strict objects with physical-line diagnostics. `Decoder` assigns dense first-appearance IDs, rejects time regression, synthesizes a `Tick` when an ordinary command advances logical time, and emits monotonically increasing transport sequences. It returns an `engine.Submission` containing a core command plus non-durable metadata.

## HTTP ingress

`cmd/berth/serve.go` starts the loopback server. `cmd/berth/demo.go` runs the canonical scenario before serving its frozen state. `internal/api/handler.go` owns route matching, admission, command submission, snapshots, journal views, replay, and SSE. `internal/api/wire.go` converts state, outcomes, candidate waterfalls, and rejections into JSON.

For a command POST, the handler calls `Decoder.DecodeBatch` before submitting work. The decoder privately projects the batch against the current immutable head, yielding one decoding and validation boundary before `engine.Engine.Submit`.

## Fenced execution

`internal/engine/types.go` defines submissions, results, immutable snapshots, records, journal ownership, and termination effects. `internal/engine/fenced.go` constructs the fenced engine and recovers its journal. `internal/engine/owner.go` is the single writer: it admits sequence-numbered work, keeps bounded out-of-order work, and processes only contiguous submissions.

An accepted command is applied, journaled and synchronized, then published as a new immutable head. A domain rejection is recorded and returned without a journal append or head change. `internal/engine/effects.go` performs post-commit termination and retains retryable operational errors. `internal/engine/clone.go` detaches returned records and effects from engine storage.

`internal/engine/naive.go` deliberately evaluates a pinned two-submission window from one stale head before either result is published. It is the negative control, not a service implementation.

## Pure domain

`internal/core/state.go` owns immutable state and durable side tables. `internal/core/command.go` defines the sealed command set. `internal/core/apply.go` dispatches commands and returns a copy-on-write state, outcome, and effect after conservation and session-accounting checks.

Supporting domain files are:

- `internal/core/bucket.go`: five-bucket partition and transfer primitive.
- `internal/core/pod.go`: drain and sealed eviction capability.
- `internal/core/candidate.go`: candidate construction and total order.
- `internal/core/lease.go`: expiry work executed by `Tick`.
- `internal/core/idem.go`: caller idempotency outcomes.
- `internal/core/fingerprint.go`: canonical FNV-1a fingerprint.

Core has no dependency on journals, HTTP, wall time, or goroutines. `internal/lint/architecture_test.go` enforces its direct-import and no-map-iteration rules.

## Journal and replay

`internal/journal/journal.go` writes headers and frames, validates a stream, and rebuilds state by replay. `internal/journal/codec.go` implements binary command/outcome encoding and CRC32C validation. Replay re-applies every frame through `State.Apply` and rejects divergent recorded outcomes.

`cmd/berth/replay.go` exposes replay from a journal or scenario. The API replay route uses retained records and snapshots to expose journal/head agreement to the browser.

## Verification paths

`cmd/berth/verify.go` runs the canonical scenario, measures the journal, builds the manifest, and compares it with `demo/baseline.json`. `internal/verify/artifacts.go` reconstructs that baseline and audits public text evidence.

`internal/verify/naive.go` derives a control workload from canonical inventory, detects accepted seat claims above capacity, and independently verifies that replay does not reconstruct the naive published head. `PrepareNaiveControl` returns that fully checked engine only after closing admission; `verify --engine naive --present` can therefore display real retained state, records, waterfall, and replay evidence without activating naive `serve`. `internal/engine/contention_test.go` compares fenced concurrent submission with its serial reference. `internal/core/ledger_rapid_test.go` checks the ledger against an independent property model.

## Console

`internal/console/handler.go` embeds `internal/console/assets/index.html`, `internal/console/assets/berth.css`, and `internal/console/assets/berth.js`. The console requests state and history, subscribes to the stream, and renders fleet seats, the placement waterfall, recovery state, and verifier verdicts. It is a reader of server-produced evidence; browser assets contain neither a prewritten state snapshot nor an authored baseline number.
