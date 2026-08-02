# berth

berth is a from-scratch rebuild of an earlier private project that remains under NDA.

berth is an authoritative multiplayer session-control demo for high-density game-server hosting, not a game client. Its authority is placement, player-seat capacity, fencing, and recovery: it chooses where a pre-formed session goes, records the seat claim, rejects stale ownership, and rebuilds the same state from durable history. It does not simulate gameplay.

## Multiplayer failure story

The demonstration starts with the failure shape that matters to a multiplayer server: an allocation commits, its acknowledgement is lost, and the caller retries. The same caller key returns the original assignment without taking capacity a second time. Later, a game-server process crashes; its ownership epoch advances, a delayed heartbeat from the former owner is rejected, and affected sessions are recovered through the recorded command history.

The frozen scenario is executed through the same decoder and fenced engine used by the local service. Its generated baseline records 63 submitted commands, 60 accepted journal frames, three expected rejections, and final fingerprint `0x2dcb4d7a77cbd8c9`. The console presents the incident as fleet seats, placement decisions, retry evidence, recovery, and replay—not as a gameplay client.

![berth operator console proving that a replayed multiplayer allocation consumed zero additional seats](docs/screenshots/dropped-ack-replay.png)

## Operations console

`berth demo` starts a loopback-only browser console over the frozen scenario. It shows fleet and pod seat partitions, retained snapshots, allocation waterfalls, journal records, and replay state. Autoplay reads those retained historical snapshots; it does not submit commands, so watching or skipping it reaches the same frozen head.

![berth fleet-seat console showing the final fingerprint, balanced capacity, reconciled claims, and game-server seat rows](docs/screenshots/fleet-seats.png)

Each live update arrives over server-sent events. The console keeps only the newest pending snapshot for a slow subscriber, so a browser does not delay command processing. It uses hand-written embedded HTML, CSS, and JavaScript with no frontend build step or external fetch.

![berth allocation waterfall showing the deterministic pod ordering beside the frozen fleet state](docs/screenshots/allocation-waterfall.png)

## Run the demo

Runtime prerequisite: Go 1.25 or newer. The demo needs only Go; it starts one local process and binds to `127.0.0.1`.

```powershell
go run ./cmd/berth demo --open
```

The command prints the generated local URL and the frozen scenario summary, and the process stops with `Ctrl+C`. The `--port 0` flag selects a free loopback port, `--no-autoplay` opens the console directly at the current head instead of walking its retained history, and `berth serve --journal PATH` continues a local journal. The default port is 8080.

Verification prerequisites are separate: `go test -race` may require the C toolchain supported by the selected Go release on the host platform. The shipped Go binary does not use CGO.

## Seat accounting

| Term | What berth means | What it means elsewhere |
| --- | --- | --- |
| Reserved | A seat claim awaiting the caller's `Confirm`; its lease can expire. | In [Agones GameServer state](https://agones.dev/site/docs/reference/gameserver/), `Reserved` is a held GameServer that is not allocatable and can return to `Ready`. |
| Occupied | A seat attached to a confirmed, active session. | Not an Agones GameServer state; Agones uses `Allocated` for a GameServer claimed by an allocation. |
| Pod | One game-server process that can host many rooms and has a fixed seat partition. | In Kubernetes and Agones, a Pod is the workload object/process container; berth has no Kubernetes integration. |
| Fleet | A compatible named group of berth pods from which placement candidates are considered. | A local grouping, not an Agones resource. |
| Draining | Both a seat bucket withdrawn from future placement and a pod flag that prevents new placement; the console distinguishes them. | Not an Agones GameServer state. Cordon/drain are Kubernetes node operations. |
| Seat | A conserved unit of player capacity; it is not an individually addressable object. | Comparable to capacity accounting such as [Agones Counters and Lists](https://agones.dev/site/docs/guides/counters-and-lists/), which berth does not replace. |
| Capacity | The fixed total of a pod's five seat buckets. | A general resource limit; [Agones player capacity](https://agones.dev/site/docs/integration-patterns/player-capacity/) is an integration pattern rather than berth's partition. |

The five buckets are Free, Reserved, Occupied, HeldForReconnect, and Draining. Every accepted transition transfers seats between those buckets, so each pod's partition remains equal to its fixed capacity. In the frozen final state, the four pods total 120 seats: 7 Free, 2 Reserved, 60 Occupied, 1 HeldForReconnect, and 50 Draining.

Agones allocation is single-phase: a GameServer allocation moves a selected GameServer to `Allocated`. berth's reserve/confirm handshake is an addition for an at-least-once caller that must retry after a lost response; it is not a replacement for Agones allocation. These distinctions were checked against the linked official documentation on 2026-08-02. High density here describes many sessions inside one game-server process, not the Packed or Distributed node placement described by [Agones scheduling and autoscaling](https://www.agones.dev/site/docs/advanced/scheduling-and-autoscaling/).

## What the Go server enforces

| Invariant | Visible mechanism |
| --- | --- |
| Per-state seat partition conservation. | Every pod keeps Free + Reserved + Occupied + HeldForReconnect + Draining equal to its fixed capacity; accepted transitions pass that check before publication. |
| Session/pod claim reconciliation. | Every placed session names a same-fleet pod, and each fleet's Reserved, Occupied, and HeldForReconnect seat totals equal its sessions' live claims. |
| Idempotent allocation replay over at-least-once delivery. | The dropped acknowledgement and retry beats return the original accepted outcome without consuming a second claim. |
| Append-sync-publish durability with replay verification. | An accepted transition is framed, appended, synced, and only then published; recovery verifies checksums, sequence, recorded outcomes, and final fingerprint. |
| Lease-epoch fencing. | Logical ticks expire reservation and reconnect leases, while a crash advances the pod epoch so a delayed heartbeat from the former owner is rejected. |
| Draining cannot evict live, reserved, or reconnect-held capacity. | Starting a drain moves only Free seats to Draining; remaining claims move there only as their normal release or expiry transitions complete. |

Placement remains deterministic outside those six state invariants. Eligible candidates sort before rejected candidates, then by fewer free seats, greater live node fill, and pod ID. Rejected commands publish a diagnostic record without changing the state version or durable accepted-command journal.

The core transition function is pure and copy-on-write. It owns no socket, file, wall clock, or goroutine; time enters as a logical `Tick` command. The fenced engine serializes accepted commands, appends and syncs durable frames, then publishes immutable snapshots for HTTP readers. Recovery verifies those frames and their recorded outcomes.

## Watch it break

The fenced verifier succeeds against the frozen baseline:

```powershell
go run ./cmd/berth verify --scenario demo/matchday.jsonl
```

The same inventory also drives a deliberate negative control. It uses a naive read-then-write engine to stage the same lost-update shape; it is not the normal server and it does not claim that a single published state partition is unbalanced.

```powershell
go run ./cmd/berth verify --engine naive
```

This command is expected to exit with status 1 and report a double issue at sequence 6: one pod with capacity 30 has accepted 32 issued seats across two sessions. Its verifier also requires the accepted journal history and published head to diverge.

For visual inspection, `--present` first proves the same fenced baseline and all three negative-control signals, then exposes the already-closed retained engine on loopback. Direct command submission remains unavailable.

```powershell
go run ./cmd/berth verify --engine naive --present --port 0 --open
```

![berth naive control evidence showing a balanced 30-seat partition and divergent history with 32 issued seats](docs/screenshots/naive-double-issue.png)

## Architecture

```text
JSONL or HTTP command
        |
shared state-aware decoder
        |
fenced single-writer engine ----> append-only CRC32C journal
        |                                  |
immutable core snapshot <-------- verified replay
        |
HTTP API, SSE, and embedded operations console
```

`internal/core` evaluates immutable seat, session, placement, lease, and epoch transitions. `internal/engine` sequences the accepted transitions and publishes snapshots. `internal/journal` frames commands and outcomes for verified replay. `internal/api` shares its decoder with the scenario runner; `internal/console` renders the resulting JSON and stream. The [architecture notes](docs/architecture.md), [code tour](docs/code-tour.md), and [verification guide](docs/verification.md) expand those paths.

## HTTP surface

The local server uses JSON success responses and `application/problem+json` errors, except for the event stream and empty health response. Unsigned 64-bit values cross JSON as strings; fingerprints use lowercase `0x` hexadecimal.

| Method | Route | Purpose |
| --- | --- | --- |
| POST | `/api/v1/commands` | Decode and submit a batch of commands. |
| GET | `/api/v1/state` | Read the current immutable snapshot. |
| GET | `/api/v1/state?at=VERSION` | Read a retained immutable snapshot by version. |
| GET | `/api/v1/stream` | Receive state snapshots as `text/event-stream`. |
| GET | `/api/v1/allocations/SESSION` | Inspect the retained placement waterfall for an allocation. |
| GET | `/api/v1/journal?from=SEQ&to=SEQ` | Read retained command and outcome records. |
| POST | `/api/v1/replay` | Reapply retained accepted records and compare the reconstructed head. |
| GET | `/healthz` | Read the empty loopback health response. |

## Test and rebuild

The baseline rebuild and verifier use:

```powershell
go build ./...
go vet ./...
go test ./... -race -count=1 -shuffle=on -timeout=12m
go run ./cmd/berth verify --scenario demo/matchday.jsonl
```

The focused checks below cover the reference ledger, immutable snapshot read path, contention, and repository rules:

```powershell
go test ./internal/core -run TestLedgerAgainstReferenceModel -count=1 -args --rapid.checks=10000
go test ./internal/engine -run TestSnapshotReadDoesNotAllocate -count=1
go test ./internal/engine -race -run TestContention -count=1 -timeout=15m
go test ./internal/lint ./internal/verify -count=1
```

## Deliberate boundaries

- No Kubernetes or Agones adapter ships; the compute substrate is an interface with a deterministic simulation.
- No game client or authoritative gameplay simulation, netcode, prediction, physics, client rendering, or frame simulation ships; gameplay authority is outside berth.
- No matchmaking quality logic ships. Sessions arrive pre-formed, and berth decides placement rather than membership.
- No authentication, TLS, public listener, or internet-facing deployment ships. HMAC placement tokens provide tamper evidence and epoch fencing, not authentication or single-use redemption.
- No multi-replica consensus ships. berth is one process with one journal, which makes the demonstrated recovery boundary explicit.
- CRC32C detects accidental journal corruption, and the FNV-1a fingerprint is a reproducible comparison value; neither is a cryptographic integrity claim.
