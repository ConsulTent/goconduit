# GoConduit

[![Go version](https://img.shields.io/github/go-mod/go-version/ConsulTent/goconduit)](https://github.com/ConsulTent/goconduit)
[![License](https://img.shields.io/github/license/ConsulTent/goconduit)](LICENSE)
[![Go Reference](https://pkg.go.dev/badge/github.com/ConsulTent/goconduit.svg)](https://pkg.go.dev/github.com/ConsulTent/goconduit)

> **Fork notice:** This is ConsulTent's independent fork of [binbandit/conduit](https://github.com/binbandit/conduit), and it doesn't track upstream. It's AI-driven: changes are developed with AI coding agents.

> "Because life's too short for complicated socket programming!" 

## Summary

GoConduit is a Go library for communication between local processes over Unix domain sockets. Each side registers handlers for message types and exchanges JSON-encoded messages. It works on Linux and Windows and depends on the Go standard library only.

## Quick start

```bash
go get github.com/ConsulTent/goconduit@main
```

The `v0.1.0` tag predates the API documented here; use the default branch until the next release is tagged.

A server that greets every client:

```go
// server
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"path/filepath"

	"github.com/ConsulTent/goconduit"
	"github.com/ConsulTent/goconduit/server"
)

func main() {
	socketPath := filepath.Join(os.TempDir(), "goconduit.sock")

	srv := server.NewServer(goconduit.DefaultServerConfig(socketPath))
	srv.Handle("greeting", func(conn *server.Connection, msg *goconduit.Message) error {
		var name string
		if err := msg.UnmarshalPayload(&name); err != nil {
			return err
		}
		return conn.Send("greeting", "Hello, "+name)
	})

	if err := srv.Start(); err != nil {
		log.Fatal(err)
	}
	defer srv.Stop()

	// Run until the process is interrupted.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	<-ctx.Done()
}
```

A client that asks for the greeting:

```go
// client
package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/ConsulTent/goconduit"
	"github.com/ConsulTent/goconduit/client"
)

func main() {
	socketPath := filepath.Join(os.TempDir(), "goconduit.sock")

	c := client.NewClient(goconduit.DefaultClientConfig(socketPath))
	replies := make(chan string, 1)
	c.Handle("greeting", func(_ *client.Client, msg *goconduit.Message) error {
		var greeting string
		if err := msg.UnmarshalPayload(&greeting); err != nil {
			return err
		}
		replies <- greeting
		return nil
	})

	if err := c.Connect(); err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	if err := c.Send("greeting", "GoConduit"); err != nil {
		log.Fatal(err)
	}
	fmt.Println(<-replies)
}
```

Run the server in one terminal and the client in another. The client prints `Hello, GoConduit`.

The programs keep the path short with `os.TempDir()`; on Linux that is the shared `/tmp`, so a socket that matters belongs in a directory only trusted users can write to (see Security).

## Specification

### Wire format

A stream of JSON objects, one per message, each written as one line by `encoding/json`'s stream encoder; there is no length prefix. A message has the shape `{"type": "<name>", "payload": <raw JSON>}`.

### Handlers

Handlers are registered per message type with `Handle`. They run synchronously on the connection's read goroutine; a handler that blocks delays later messages on that connection. A message with an unregistered type is logged at Warn and skipped. A handler's error is logged; the connection stays open. Payloads are decoded with `UnmarshalPayload`.

### Configuration

`ServerConfig`:

| Field | Default | Meaning |
| --- | --- | --- |
| `SocketPath` | (required) | Filesystem path of the Unix domain socket to serve on. |
| `SocketPermissions` | 0666 | POSIX only; no effect on Windows, where access comes from directory ACLs. |
| `Logger` | nil | nil means `slog.Default()`, chosen once at construction. |
| `ReadTimeout` | 30 s | Maximum time to read a single message from a client. |
| `WriteTimeout` | 30 s | Maximum time to write a single message to a client. |
| `MaxMessageSize` | 32 MiB | Read budget per message; see Limits. |

`ClientConfig`:

| Field | Default | Meaning |
| --- | --- | --- |
| `SocketPath` | (required) | Filesystem path of the Unix domain socket to connect to. |
| `Logger` | nil | nil means `slog.Default()`, chosen once at construction. |
| `ReadTimeout` | 30 s | Maximum time to read a single message from the server. |
| `WriteTimeout` | 30 s | Maximum time to write a single message to the server. |
| `MaxMessageSize` | 32 MiB | Read budget per message; see Limits. |
| `Reconnect` | true | Reconnect when the connection is lost. |
| `ReconnectDelay` | 5 s | Delay between reconnection attempts. |

A config is copied at construction: changing it afterwards has no effect.

### Limits

`MaxMessageSize` and `ReadTimeout` apply per message; an idle connection is never closed for lack of traffic. `ReadTimeout` and `WriteTimeout` act only when they are positive; zero or less disables them. A message that is still incomplete after `MaxMessageSize` bytes have been read for it, or that does not finish within `ReadTimeout`, ends that connection.

The budget covers only bytes read for that message: the JSON decoder reads ahead, and those bytes are charged to the message being decoded, so a message that arrives pipelined behind another one can exceed `MaxMessageSize` by up to `MaxMessageSize`. A write that does not finish within `WriteTimeout` returns an error from `Send`.

### Starting and stopping

`Start` binds first and returns once the socket is bound; connections are accepted in the background. If the bind fails, `Start` dials the path: a live server, or a failure it cannot classify, yields an error wrapping `ErrSocketInUse` and the path is left alone; a path that is provably stale (the dial is refused, the path is missing, or it is a plain file) is removed and the bind is retried once; a directory is never removed. `Stop` closes the listener and every connection and removes the socket file only if the server was started; it is safe to call more than once.

### Errors

| Error | Returned |
| --- | --- |
| `server.ErrSocketInUse` | from `Start` |
| `server.ErrServerStopped` | from `Start` after `Stop` |
| `client.ErrNotConnected` | from `Send` before `Connect` succeeds, during a reconnect or after `Close` |
| `client.ErrClientClosed` | from `Connect` and `ConnectWithRetry` after `Close` |

### Reconnection

`Connect` dials once. With `Reconnect` on, a client whose connection drops retries every `ReconnectDelay` until it connects or is closed; `Send` returns `ErrNotConnected` meanwhile. `ConnectWithRetry` waits for a server that is not up yet while `Reconnect` is on; with it off, it behaves like `Connect`.

### Concurrency

`Send`, `Connection.Send` and `Broadcast` may be called from several goroutines; writes on one connection are serialized, so messages never interleave.

## Platforms

| OS | Status |
| --- | --- |
| Linux | Supported; the race detector needs cgo. |
| Windows | Supported on Windows 10 version 1803 and later; Unix domain sockets only; a socket path is limited to 107 bytes; `SocketPermissions` has no effect, access is controlled by the directory's ACLs. |
| macOS | Untested; no macOS-specific code; socket path limit 103 bytes. |

The release workflow runs the suite on Ubuntu and Windows runners when dispatched. Named pipes and TCP loopback are not supported transports.

### Security

On POSIX, access follows the socket's file permissions: 0666 by default lets every local user connect, so the socket should live in a directory only trusted users can write to. On Windows, access follows the directory's ACLs.

## Examples

The `examples/pingpong` and `examples/chat` programs are complete, runnable programs. They use hard-coded `/tmp` socket paths and run only on POSIX systems.

## Contributing

Contributions are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for the workflow and the platform notes.

## License

MIT. See [LICENSE](LICENSE).

- Copyright (c) 2024 Brayden Moon: original author ([binbandit/conduit](https://github.com/binbandit/conduit))
- Copyright (c) 2026 ConsulTent Pte. Ltd.: fork changes
