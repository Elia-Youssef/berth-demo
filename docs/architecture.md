# Architecture

berth is a single-process, single-writer session-control service for high-density game-server processes. It is authoritative for accepting pre-formed sessions, placing seats, recording command order, fencing stale pod ownership, and recovering state. It has no gameplay authority: it does not form matches, run simulation or netcode, or render a game client.

## Dependency direction

```text
JSONL / HTTP / console
        |
        v
api decoder and handler ---> engine ---> core
        |                    |
        |                    +--> journal
        +--> embedded console assets
```

`internal/core` is the pure domain boundary: no I/O, clock, goroutine, HTTP, or other internal package. `internal/engine` supplies ordered execution, immutable snapshot publication, journal ownership, and post-commit termination effects. `internal/journal` owns durable encoding and replay. `internal/api` maps JSONL and HTTP to commands; `internal/console` embeds the browser assets. `internal/substrate` is a simulated terminator.

This is not a distributed control plane. One writer owns one journal and in-memory head; there is no replication, consensus, authentication, TLS, Kubernetes integration, or public listener. The server binds loopback by default.

## Commit and rejection sequence

The fenced engine admits transport-sequenced work and processes only the next contiguous sequence. It calls pure `State.Apply` for each command.

For an accepted transition it:

1. obtains a new immutable state, outcome, and derived effect;
2. appends one command/outcome frame and synchronizes the journal;
3. installs and publishes the immutable head and record;
4. makes the completed request result available to its caller; then
5. makes any termination capability eligible for asynchronous substrate work.

A termination failure is retried without rolling back the durable state. A domain rejection instead publishes a record at the existing head version, returns its typed error, and does not append a frame. In the canonical scenario, this produces 63 results but 60 durable frames. Every accepted transition checks widened occupancy conservation and reconciles session claims with Reserved, Occupied, and HeldForReconnect seats.

## Journal and recovery

`internal/journal` writes a 14-byte big-endian header:

```text
"BRTH" (4 bytes) | format version (uint16) | logical origin (int64 encoded as uint64)
```

An accepted command is a frame:

```text
body length (uint32) | body | CRC32C (uint32)
```

The body contains sequence (`uint64`), command kind (`uint8`), command fields in declared binary order, and outcome (pod `uint32`, session `uint32`, seats `uint16`, epoch `uint32`, version `uint64`). UTF-8 strings carry a `uint32` byte length; slices carry a `uint32` count. The Castagnoli CRC32C covers exactly the length prefix plus body, never the CRC field.

Recovery validates header, frame bounds, CRC, and increasing sequences, then re-applies complete frames from an empty state. Every recomputed outcome must equal its recorded outcome. An incomplete final frame is ignored and marked truncated; malformed headers, complete corrupt frames, sequence regressions, rejected replay, and outcome mismatches fail recovery. Recovery recomputes pending termination capabilities from draining pods without live seats.

## Seat partition and draining

A pod has a conserved five-bucket partition:

| Bucket | Meaning | Transitions into it |
| --- | --- | --- |
| Free | eligible capacity | initial pod; release/expiry when not draining |
| Reserved | awaiting confirmation | allocation from Free |
| Occupied | active session seat | confirmation; reconnect |
| HeldForReconnect | reconnect-window seat | disconnect |
| Draining | withdrawn capacity | drain from Free; release/expiry after drain |

Confirmation is Reserved to Occupied. Disconnect is Occupied to HeldForReconnect; reconnect reverses it. `Tick` expires reservation and reconnect leases. Pod crash advances its epoch and attempts deterministic replacement. The sole post-construction occupancy mutation transfers equal seat counts between buckets.

“Draining” has two meanings. `Pod.Draining` is the pod-level placement control and deadline. The `Draining` bucket holds seat capacity withdrawn from future placement. Draining a pod moves all Free seats into the bucket; Reserved, Occupied, and HeldForReconnect seats remain live until reclaimed. A sealed eviction capability exists only when those live buckets are empty.

## Determinism and JSON

For a fleet, candidates sort by: eligible before rejected; fewer Free seats first; greater node live fill (Reserved + Occupied + HeldForReconnect) first; then lower pod ID. Cordoned, draining, and insufficient-capacity pods remain as rejected candidates, so the waterfall is inspectable.

The decoder assigns dense pod, fleet, session, and player IDs in first-appearance order. Core fingerprinting is FNV-1a over canonical state order; production core code does not range maps. The canonical final fingerprint is `0x2dcb4d7a77cbd8c9`.

All `uint64` values crossing JSON use decimal strings, including sequence and version. A fingerprint is lowercase `0x` plus sixteen hexadecimal digits. Fixed-width IDs and seat counts remain JSON numbers.

## HTTP and console boundary

`internal/api` serves health, commands, state, state stream, allocation waterfall, journal, and replay. Success is JSON except SSE state streaming; failures are `application/problem+json`. JSONL and HTTP share the decoder and therefore name-registry, logical-time, synthesized-tick, and command rules.

The deliberate naive control is never available through `serve`. Its presentation path first proves the canonical fenced baseline, lost update, cross-history double issue, and journal/head replay mismatch. Only then does it expose the already-closed engine on loopback. The API keeps the state-derived capacity verdict `BALANCED`, adds the verified history-derived `DIVERGED` line, and rejects command submission before decoder projection so the retained evidence remains read-only.

`internal/console` embeds local HTML, CSS, and JavaScript. The browser reads API snapshots and SSE; it owns no baseline, injects no autoplay commands, and makes no placement decision. It renders text through DOM nodes and `textContent`. A slow SSE subscriber has a capacity-one latest-wins slot and cannot back-pressure the engine.
