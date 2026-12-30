# AGENTS.md

Workspace instructions for ZCode agents working in this repository.

goconduit contributions are AI-assisted and follow a fixed workflow. Before
making any change, read — in this order:

1. `README.md` — the user-facing contract (wire format, configuration,
   limits, platforms, errors).
2. `CLAUDE.md` — architecture, commands, and testing rules.
3. `CONTRIBUTING.md` — the contribution workflow and the skills to load.
4. `SKILLS.md` — the upstream sources of those skills.

While executing a planned task, keep the SDD ledger under `.superpowers/sdd/`
(gitignored, never committed) current.

## Contracts an agent must not break

- Config is frozen at construction: mutating the `ServerConfig` or
  `ClientConfig` passed to `NewServer` or `NewClient` afterwards has no
  effect.
- Never remove a socket path that may be live: `Start` binds first and
  probe-dials the path when the bind fails; only a provably stale path is
  removed, and a directory is never removed.
- The two read loops — `handleConnection` in the server and `handleMessages`
  in the client — refill `limited.N`, clear the read deadline and block in
  `decoder.More()` before each `Decode`. They change together or not at all.
- `test/` socket tests take their path from the `shortSocketDir` helper,
  never `t.TempDir()`; the socket examples take theirs from `newTempSocket`.
  A Unix socket path is limited to 107 bytes on Windows and Linux.
- Log through the resolved `logger` field, not `config.Logger`: a nil
  `Logger` config resolves to `slog.Default()` once, in `NewServer` and
  `NewClient`.
- Handlers run on the connection's read goroutine; a handler that blocks
  delays every later message on that connection.
- The stream reply suffixes `.chunk`, `.done` and `.error` (derived from the
  request type) are reserved while a stream of that type is in flight.
- Stream chunks arrive in order and the sequence number is verified:
  strictly increasing from 0, no gaps; a violation aborts the stream with an
  error and is logged.
- Exactly one stream may be in flight per client: a second `StreamCall`
  while one waits returns `ErrStreamInFlight`.
- The library is pure Go: it must build and test with `CGO_ENABLED=0`. The
  race detector's cgo is the Go toolchain's, never the library's; it needs a
  C compiler on Linux and Windows and none on macOS. In Git Bash on Windows,
  put MSYS2's `ucrt64/bin` before Git for Windows' `mingw64/bin` on `PATH`
  (`export PATH="/d/msys64/ucrt64/bin:$PATH"`), or the build fails with
  `cgo.exe: exit status 2`.
- The `example_test.go` files beside the packages are godoc examples in
  external `*_test` packages, each with an `// Output:` block verified by
  `go test`.
- A behavior change to an exported symbol updates its godoc, `llms.txt`, any
  example that shows it and the README, CLAUDE.md and AGENTS.md sections that
  describe or state it.
- No new third-party dependency without maintainer approval: the library is
  standard library only.
