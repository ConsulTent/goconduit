# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

`github.com/ConsulTent/goconduit`: a small Go library for Unix-domain-socket IPC between local processes. It uses only the standard library and has no external dependencies, and it is pure Go: it builds and tests with `CGO_ENABLED=0`. `go.mod` requires Go 1.27, and CI runs Go 1.27.5.

Documentation map: README.md is the user-facing contract; the godoc of the root, `client` and `server` packages is the API reference, and its `Example` functions are verified by `go test`; `llms.txt` is the LLM-oriented summary; `AGENTS.md` is the agent entry point — keep them in step with the code and with each other.

This is ConsulTent's independent fork of `binbandit/conduit`. Changes aren't sent upstream.

## Commands

```bash
go build ./...
go vet ./...
go test ./...                                   # ./test suite plus the godoc examples beside the packages
CGO_ENABLED=0 go build ./... && CGO_ENABLED=0 go vet ./... && CGO_ENABLED=0 go test -count=1 ./...   # the pure-Go lane CI runs
go test -race -count=1 ./test                   # tests are concurrent; use -race when touching client/server
GOEXPERIMENT=nojsonv2 go test -race ./test      # classic encoding/json decoder (CI runs both)
go test ./test -run TestClientReconnect -v      # single test
go run ./examples/pingpong server               # then: go run ./examples/pingpong client
go run ./examples/chat server                   # then: go run ./examples/chat client <username>
```

There's no Makefile or linter config. CI is two workflows, both manual. `.github/workflows/test.yml` runs on `workflow_dispatch` (and can be called through `workflow_call`) on Go 1.27.5 with a `fail-fast: false` matrix over `ubuntu-latest`, `windows-latest` and `macos-latest`. Every leg runs `go test -v ./...` twice (default jsonv2 decoder, then the same command via a `GOEXPERIMENT: nojsonv2` step env — semantically unchanged, but set as env because windows runners use PowerShell, which can't run `VAR=val cmd` inline), the pure-Go lane (`CGO_ENABLED=0` build, vet and test) and the race gate (`go test -race -count=1 ./test`, in both decoder modes; macOS runs it with `CGO_ENABLED=0`). The ubuntu leg also cross-compiles for darwin/amd64 with cgo disabled. `.github/workflows/release.yml` (`Manual Release`, `workflow_dispatch` with a `version` input) calls `test.yml` and tags the release only when every leg is green. Nothing runs on push or pull requests.

## Architecture

- **Root package `goconduit`** holds the shared pieces: `Message` (`types.go`) and `ServerConfig`/`ClientConfig` with their `Default*Config` constructors (`config.go`). The config `Logger` fields are `*slog.Logger`; the `Default*Config` constructors leave them nil, and `NewServer`/`NewClient` resolve nil to `slog.Default()` once at construction. `server/` and `client/` both import the root package. They never import each other.
- **Wire format:** a stream of JSON objects `{"type": "...", "payload": <raw JSON>}`, written with `json.Encoder` and read with `json.Decoder`. There's no length prefix. `Payload` is a `json.RawMessage`, and handlers decode it with `msg.UnmarshalPayload(&v)`.
- **Dispatch:** both sides keep a `map[string]Handler` keyed by message type and filled by `Handle()`. Each connection has one read goroutine, and handlers run synchronously inside it, so a slow handler blocks further reads on that connection. Messages with an unknown type are logged at Warn and skipped. `HandleStream` wraps its pump into the same handler map under the request type: the wrapper invokes the `StreamHandler`, pumps the reader as `<T>.chunk` base64 messages and sends the `<T>.done`/`<T>.error` trailer — also inside the read goroutine, so a stream blocks that connection's reads for its duration.
- **Server** (`server/server.go`): `Start()` binds first and refuses with `ErrSocketInUse` if the path is served by a live server, or `ErrServerStopped` if the server was already stopped (stale files are removed and the bind retried). On POSIX the socket is `chmod`ed to `SocketPermissions`; on Windows the chmod is skipped (protection comes from directory ACLs). Each accepted conn becomes a `*Connection`, which has an ID and `Send`. `Broadcast` snapshots the connection set under the server's RLock and sends outside it. `Stop()` is idempotent through `sync.Once`. It closes the listener and all conns, and removes the socket file only if the server started.
- **Client** (`client/client.go`): `Connect()` dials and spawns `handleMessages`. When that read loop exits and `Reconnect` is true (the default) and the client isn't closed, its deferred func calls `ConnectWithRetry()`. That call blocks until it connects or `Close()` is called, and the new `Connect` starts a fresh read goroutine. The client's own errors are `client.ErrNotConnected` and `client.ErrClientClosed`. `StreamCall` additionally returns `client.ErrStreamFailed` (producer `.error` trailer) and `client.ErrStreamInFlight` (second concurrent stream).

## Non-obvious behavior

- **The server and client read loops must stay in sync.** Before each `Decode`, both `handleConnection` and `handleMessages` refill the per-message budget by assigning `limited.N = MaxMessageSize` on their per-connection `io.LimitedReader`, clear the read deadline, and block in `decoder.More()`. That's how `MaxMessageSize` and `ReadTimeout` end up applying per message while idle connections stay open.
- **Config is frozen at construction** — mutating the passed `ServerConfig`/`ClientConfig` afterwards has no effect.

## Tests

- Behavioral tests are black-box in `package test` under `test/`. The only `_test.go` files next to the source are the `example_test.go` files in the root, `client/` and `server/`: godoc examples in external `*_test` packages, each with an `// Output:` block that `go test` verifies. They run under `go test ./...` but outside the `./test`-only race gate. The stream primitive's tests live in `test/stream_test.go`.
- `test/` tests that bind a socket get their path from the `shortSocketDir` helper (a short-lived temp dir + `t.sock`): Windows AF_UNIX caps `sun_path` at 108 bytes, and `t.TempDir` embeds the test name, which long test names blow past.
- `test/` tests silence logging with `cfg.Logger = slog.New(slog.DiscardHandler)`, and they synchronize with buffered channels plus `time.After` timeouts. The reconnect test polls `IsConnected` in two phases and the broadcast test retries `Broadcast` under a deadline (no sleeps).
- `Start` skips the socket chmod on Windows: chmod is the POSIX access control; on Windows protection comes from directory ACLs.
- `go test -race` works on Windows: on Linux and Windows it needs a C compiler on `PATH`, on macOS none. In Git Bash, MSYS2's `ucrt64/bin` must come before Git for Windows' `mingw64/bin` (`export PATH="/d/msys64/ucrt64/bin:$PATH"`); otherwise gcc's `cc1.exe` loads Git's incompatible DLLs, cannot start, and the build fails with `runtime/cgo: cgo.exe: exit status 2` and no compiler output.
- The `examples/pingpong` and `examples/chat` mains keep hard-coded `/tmp/*.sock` paths and are POSIX-only at runtime — on Windows the bind fails.
