# Verification

This document records reproducible checks for the current implementation. Release-candidate evidence is recorded only after the same checks run against the exact candidate commit.

The module declares Go 1.25.0 in `go.mod`. The checked-in CI workflow runs build, vet, and ordinary tests on `ubuntu-latest` and `windows-latest`, at Go 1.25.x and stable. Race, contention, allocation, fuzz, lint, and repository checks run on Linux. A local Windows run can execute the same commands, but the CI matrix supplies cross-platform coverage.

Observed on 2026-08-02:

| Environment | Scope | Result |
| --- | --- | --- |
| Windows/amd64, Go 1.26.1 | Build, vet, ordinary tests, fenced verification, Rapid 10,000, snapshot allocation, architecture lint, API, and console | Passed locally; the race suite was not run because this host has CGO disabled and no C compiler on `PATH`. |
| `windows-latest`, Go 1.25.x and stable | Build, vet, and ordinary tests | Passed in the [main quality-gate run](https://github.com/Elia-Youssef/berth-demo/actions/runs/30758532755). |
| `ubuntu-latest`, Go 1.25.x and stable | Build, vet, ordinary tests, contention and full race suites, allocation, fuzz, lint, and repository checks | Passed in the same quality-gate run. |

The linked run covers implementation revision `722db9f1a4ffcdcf826922570a58d6e002543e70`; it is supporting history, not evidence for a later release candidate.

## Rebuild and frozen baseline

Run from the repository root in PowerShell or a POSIX shell:

```text
go build ./...
go vet ./...
go test ./... -count=1
go run ./cmd/berth verify --scenario demo/matchday.jsonl
go run ./cmd/berth verify --print-fingerprint
```

Build and vet complete without output on success. The verifier's observed output is:

```text
verified 0x2dcb4d7a77cbd8c9
```

The fingerprint-only command prints:

```text
0x2dcb4d7a77cbd8c9
```

On Windows, the same fingerprint was observed with both scheduler settings:

```powershell
$env:GOMAXPROCS = '1'
go run ./cmd/berth verify --print-fingerprint
$env:GOMAXPROCS = '16'
go run ./cmd/berth verify --print-fingerprint
Remove-Item Env:GOMAXPROCS
```

Both invocations printed `0x2dcb4d7a77cbd8c9`. The POSIX equivalents are `GOMAXPROCS=1 go run ./cmd/berth verify --print-fingerprint` and the same command with `GOMAXPROCS=16`.

`demo/baseline.json` is generated evidence, not an editable expectation. Its observed summary is 41 JSONL lines, 63 commands and results, 60 durable frames, and 5,606 journal bytes. Final version is 60. The fleet partition is 7 Free, 2 Reserved, 60 Occupied, 1 HeldForReconnect, and 50 Draining. The baseline records one each of `capacity-exhausted`, `reconnect-window-closed`, and `stale-epoch`.

To regenerate rather than compare the frozen baseline:

```text
go run ./cmd/berth verify --scenario demo/matchday.jsonl --emit-baseline
```

That command writes `demo/baseline.json`; use it only for a reviewed canonical-scenario change.

## Concurrency and negative control

```text
go test ./internal/engine -race -run '^TestContention(Naive)?$' -count=1 -timeout=15m
go test ./internal/core -run '^TestLedgerAgainstReferenceModel$' -count=1 -args --rapid.checks=10000
```

The 10,000-check property run observed on the current tree completed successfully:

```text
ok   github.com/Elia-Youssef/berth-demo/internal/core
```

The negative control must fail, preserving its nonzero status:

```text
go run ./cmd/berth verify --engine naive --scenario demo/matchday.jsonl
```

Its observed diagnostic is:

```text
double issue at sequence 6: pod 0 capacity 30, issued 32, sessions [0 1]
exit status 1
```

The naive path accepts overlapping history from a stale read and publishes a head that does not account for every issued seat. Its published partition can still balance; the failure is journal/history-to-head reconciliation, not a per-state partition-sum failure.

The same negative control has a read-only evidence presentation:

```text
go run ./cmd/berth verify --engine naive --present --port 0
```

It first performs the unchanged fenced comparison and all three negative-control checks, then prints one loopback URL ending in `/?present=1&autoplay=0`. The retained head observed during capture was version 7 with fingerprint `0x770ecbd0fa1ac8ac`. Its server-produced lines were:

```text
30 = 14 FREE + 16 RSV + 0 OCC + 0 HELD + 0 DRAIN | BALANCED
DIVERGED at seq 6 — 32 seats issued against capacity 30
```

A command POST returns 503 `engine-unavailable`; state and replay remain readable, and replay reports `matches:false`.

## Screenshot evidence

The four checked-in PNGs were captured on 2026-08-02 from real loopback processes. Start the canonical process with `go run ./cmd/berth demo --port 0 --no-autoplay`. Fleet and waterfall captures use the printed origin plus `?present=1&autoplay=0&at=60`. The dropped-ack capture uses `?autoplay=1` and waits for the console to report that accepted version 25 advanced to replayed version 27 with zero additional seats. Start the naive frame with the presentation command above and use its exact printed URL.

The browser capture contains no browser chrome or pointer. Its native raster output was re-encoded once as PNG without cropping, overlays, composition, generated content, or pixel retouching.

| File | Dimensions | SHA-256 | Visible evidence |
| --- | --- | --- | --- |
| `docs/screenshots/fleet-seats.png` | 1280×720 | `e5c4407789129a7dd15ea8a43dd7fc4185f07cead93b89d50b51cbbf275544fe` | Version 60 fingerprint, final seat partition, `BALANCED`, `RECONCILED` |
| `docs/screenshots/allocation-waterfall.png` | 1600×1299 | `df5af3141843925ad8e70197197289584b053f7293767241e1814633e70862ef` | Same frozen head plus the complete server-ordered `alpha` candidate table |
| `docs/screenshots/dropped-ack-replay.png` | 1600×900 | `fc35135a104ecde0b1a79e29814433387fba1d7f00f1fbc48bf3a3951014ca8b` | Accepted version 25, replayed version 27, zero extra seats, final fingerprint and both verdicts |
| `docs/screenshots/naive-double-issue.png` | 1600×900 | `1757e90c50072f2e4b262c47fddcfbbe76d83907320ab94822eb3ecb624ae542` | Version 7 fingerprint, balanced 30-seat head and history-derived 32-seat divergence |

## Race, allocation, and architecture

The full race run is distinct from the ordinary cross-platform test matrix:

```text
go test ./... -race -count=1 -shuffle=on -timeout=12m
```

Race-enabled Go builds may require a working platform C toolchain. That is a test prerequisite, not a claim that the normal binary uses CGO.

The snapshot-read allocation gate is intentionally non-race because its test file has the `!race` build tag:

```text
go test ./internal/engine -run '^TestSnapshotReadDoesNotAllocate$' -count=1
```

Its observed result is:

```text
ok   github.com/Elia-Youssef/berth-demo/internal/engine
```

It requires exactly zero allocations per `Snapshot` read; it does not make an allocation-free claim for copy-on-write state transitions.

R1 and R2 are enforced with:

```text
go test ./internal/lint -count=1
```

R1 checks direct production-core imports against an allowlist. R2 uses type information to reject map iteration, including named map types. The observed result is:

```text
ok   github.com/Elia-Youssef/berth-demo/internal/lint
```

## API, presentation, and repository checks

The focused embedded-asset MIME check is:

```text
go test ./internal/console -run '^TestHandlerRoutesAndHeaders$' -count=1
```

It passed on the observed Windows run. The test requires `text/html; charset=utf-8` for `/`, `text/css; charset=utf-8` for `/assets/berth.css`, and `application/javascript; charset=utf-8` for `/assets/berth.js`; it also requires `no-store`, `nosniff`, and a content security policy. The broader API, console, and verifier checks also passed:

```text
go test ./internal/api ./internal/console -count=1
go test ./internal/verify -count=1
```

The active console colors were measured with the relative-luminance contrast formula against `#183045`, the brightest declared body-gradient stop and therefore the lowest-ratio declared background. This source-reading command reproduces the measurement:

```text
python3 - <<'PY'
from pathlib import Path
import re

css = Path("internal/console/assets/berth.css").read_text(encoding="utf-8")
tokens = dict(re.findall(r"--([a-z]+):\s*(#[0-9a-f]{6})", css))
background = "#183045"
assert background in css

def luminance(color):
    channels = [int(color[index:index + 2], 16) / 255 for index in (1, 3, 5)]
    linear = [value / 12.92 if value <= 0.04045 else ((value + 0.055) / 1.055) ** 2.4 for value in channels]
    return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2]

back = luminance(background)
for name in ("ink", "muted", "accent", "warn", "bad", "free", "reserved", "occupied", "held", "draining"):
    front = luminance(tokens[name])
    ratio = (max(front, back) + 0.05) / (min(front, back) + 0.05)
    print(f"{name}: {ratio:.2f}:1")
PY
```

The observed ratios were: ink 11.52:1, muted 5.15:1, accent 8.91:1, warn 9.10:1, bad 5.62:1, free 6.71:1, reserved 8.55:1, occupied 8.91:1, held 5.54:1, and draining 5.89:1. Disabled-control colors are deliberately outside this active-text measurement.

The CI repository check rejects CRLF in public text and prohibited Node/build paths. This equivalent also includes an unstaged documentation candidate while excluding ignored private files:

```text
python3 - <<'PY'
from pathlib import Path, PurePosixPath
import subprocess
listed = subprocess.check_output(["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"]).split(b"\0")
files = [item.decode("utf-8") for item in listed if item]
forbidden_names = {"Dockerfile", "Makefile", "package.json", "package-lock.json"}
forbidden_parts = {"dist", "node_modules"}
text_suffixes = {".css", ".go", ".html", ".js", ".json", ".jsonl", ".md", ".txt", ".yaml", ".yml"}
violations = []
for filename in files:
    path = PurePosixPath(filename)
    if path.name in forbidden_names or forbidden_parts.intersection(path.parts):
        violations.append(f"forbidden path: {filename}")
    if path.suffix in text_suffixes and b"\r\n" in Path(filename).read_bytes():
        violations.append(f"CRLF text: {filename}")
if violations:
    raise SystemExit("\n".join(violations))
print(f"LF-only public text: {sum(PurePosixPath(name).suffix in text_suffixes for name in files)} files")
PY
```

The observed result was `LF-only public text: 94 files`.

The verifier-package result observed on the current tree was:

```text
ok   github.com/Elia-Youssef/berth-demo/internal/verify
```

Finally, verify module hygiene:

```text
go mod tidy
git diff --exit-code -- go.mod go.sum
```

Inspect and reconcile any module-file diff before continuing; this pair is a cleanliness check, not a change to ignore.

## Release command sequence

The complete local release sequence is:

```text
go build ./...
go vet ./...
gofmt -l .
go test ./... -race -count=1 -shuffle=on -timeout=12m
go test ./internal/core -run TestLedgerAgainstReferenceModel -count=1 -args --rapid.checks=10000
go test ./internal/engine -run TestSnapshotReadDoesNotAllocate -count=1
go test ./internal/engine -race -run TestContention -count=1 -timeout=15m
go test ./internal/lint ./internal/verify -count=1
go run ./cmd/berth verify --scenario demo/matchday.jsonl
golangci-lint run
go mod tidy
git diff --exit-code -- go.mod go.sum
```

Every command in that block must exit zero and `gofmt -l .` must print nothing. The deliberately failing naive verifier is run separately with its required exit status and diagnostic shown above.
