# Design: Windows target, Windows tests, pre-existing stability fixes

Date: 2026-12-11 · Status: approved (presented via plan mode; executed through sccgo-lite SDD)

## Intent and why

goconduit is a Unix-socket IPC library whose test suite hard-codes `/tmp/conduit_*.sock`
paths — on Windows those resolve to `D:\tmp\...` and every integration test fails at
AF_UNIX bind. The operator wants Windows as a supported target, the test suite green on
Windows, and the seven pre-existing concurrency/correctness issues (deferred during the
ponytail-cuts reductions branch) fixed.

## Goals, non-goals, anti-goals

- **Goal:** `go test ./...` green on Windows locally and on a windows CI leg; the seven
  ledgered issues fixed with deterministic tests where the defect is deterministically
  reachable.
- **Non-goal:** renaming or re-theming the wire protocol; supporting pre-Win10 (AF_UNIX
  floor is Win10 1803+); abstracting the transport behind an interface.
- **Anti-goal:** named pipes / a `Network` config field — rejected following the
  sibling-repo mouthwash precedent (`internal/ipc` runs AF_UNIX everywhere including
  Windows, one `runtime.GOOS` chmod branch, no build-tag files); adding a transport
  abstraction would be a dependency-shaped guess nobody asked for.

## Approaches considered

1. **AF_UNIX everywhere (CHOSEN)** — mouthwash precedent; minimal API change (one new
   exported sentinel `ErrSocketInUse`, one `ErrServerStopped`); Windows caveats
   documented (path ≤108 bytes, chmod is POSIX-only, `-race` cannot build on Windows).
2. **Named pipes on Windows** — idiomatic Windows IPC but a new transport surface
   (config field, dial/listen branching, examples, tests ×2); rejected: gold relative
   to the ask, and mouthwash proves AF_UNIX suffices on modern Windows.
3. **TCP on localhost** — rejected: changes the security model (loopback TCP is
   reachable by other local users; AF_UNIX/ACLs are not).

## Decisions (operator-ratified or house-precedent)

- CI: `release.yml` gains an ubuntu+windows `strategy.matrix`; race gate and release
  step stay ubuntu-only (`-race` needs cgo, absent on the Windows runner); the windows
  leg is advisory and named as such in CLAUDE.md.
- Stale sockets: `Start()` binds first; on bind failure it probe-dials (250ms) —
  unambiguously stale → remove and rebind; live or unclassifiable → `ErrSocketInUse`
  (probe connection closed; conservative wrap carries the probe error). Probe errors
  are classified by typed errno (`errors.Is(syscall.ECONNREFUSED)` + stat branch),
  never by string match (Windows wording differs).
- `Start` after `Stop` → `ErrServerStopped`; a pre-bind done-check makes the sentinel
  deterministic and keeps a stopped server from touching the filesystem.
- The seven pre-existing fixes: Connect/Close fd-leak window (critical-section check +
  Connect-vs-Connect pin), per-connection `writeMu` write serialization + Broadcast
  snapshot outside the lock, listener assigned under the lock, collision-safe
  connection IDs (`conn_<pid>_<atomic counter>`), config frozen at construction
  (shallow copy + godoc), decode-error logging suppressed while stopping.
- Tests: short temp dirs (`os.MkdirTemp("", "gocd")`), never `t.TempDir()` (embeds the
  test name; Windows AF_UNIX caps the full path at 108 bytes); the two inherited
  timing sleeps become bounded polls (two-phase reconnect poll with phase 1 pinned to
  the Stop→restart window; retry-broadcast until both channels receive).

## What's left to the builder

Task breakdown, commit granularity, and exact test bodies live in the SDD plan
(`.superpowers/sdd/windows-stability/windows-stability.md`, gitignored) and its task
briefs. Breaking-change inventory for the next release: additive `ErrSocketInUse` /
`ErrServerStopped`; `Start()` on a live server's path fails; `Start()` on an
already-stopped server errors; `Start()` on an already-running server fails;
config frozen at construction; `Stop()` on a never-started server no longer removes
the path.

## Known residuals (accepted, documented)

- Probe→remove TOCTOU microsecond window (no atomic create-or-bind in Go's net package;
  today's unconditional `RemoveAll` is a strictly wider form of the same race).
- Accept-loop persistent-error spin (pre-existing, unchanged).
- `-race` cannot run on Windows (cgo); the Linux race gate covers it in CI.
