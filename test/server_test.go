package test

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ConsulTent/goconduit"
	"github.com/ConsulTent/goconduit/client"
	"github.com/ConsulTent/goconduit/server"
)

// TestServerStartStop tests that the server starts and stops cleanly.
func TestServerStartStop(t *testing.T) {
	socketPath := filepath.Join(shortSocketDir(t), "t.sock")

	cfg := goconduit.DefaultServerConfig(socketPath)
	cfg.Logger = slog.New(slog.DiscardHandler)
	s := server.NewServer(cfg)

	if err := s.Start(); err != nil {
		t.Fatalf("Failed to start server: %v", err)
	}

	// Check that the socket file was created
	if _, err := os.Stat(socketPath); os.IsNotExist(err) {
		t.Fatalf("Expected socket file %s, got none", socketPath)
	}

	// Stop the server
	if err := s.Stop(); err != nil {
		t.Fatalf("Failed to stop server: %v", err)
	}

	// Socket file should be removed
	if _, err := os.Stat(socketPath); !os.IsNotExist(err) {
		t.Fatalf("Expected socket file to be removed, but it still exists")
	}
}

// TestServerBroadcast tests that the server can broadcast messages to all clients.
func TestServerBroadcast(t *testing.T) {
	socketPath := filepath.Join(shortSocketDir(t), "t.sock")

	serverCfg := goconduit.DefaultServerConfig(socketPath)
	serverCfg.Logger = slog.New(slog.DiscardHandler)
	srv := server.NewServer(serverCfg)

	// No special handler needed, we will broadcast manually.
	if err := srv.Start(); err != nil {
		t.Fatalf("Failed to start server: %v", err)
	}
	defer srv.Stop()

	clientCfg := goconduit.DefaultClientConfig(socketPath)
	clientCfg.Logger = slog.New(slog.DiscardHandler)

	c1 := client.NewClient(clientCfg)
	if err := c1.Connect(); err != nil {
		t.Fatalf("Client1 failed to connect: %v", err)
	}
	defer c1.Close()

	c2 := client.NewClient(clientCfg)
	if err := c2.Connect(); err != nil {
		t.Fatalf("Client2 failed to connect: %v", err)
	}
	defer c2.Close()

	received1 := make(chan string, 1)
	c1.Handle("announcement", func(_ *client.Client, msg *goconduit.Message) error {
		var m string
		if err := msg.UnmarshalPayload(&m); err != nil {
			return err
		}
		received1 <- m
		return nil
	})

	received2 := make(chan string, 1)
	c2.Handle("announcement", func(_ *client.Client, msg *goconduit.Message) error {
		var m string
		if err := msg.UnmarshalPayload(&m); err != nil {
			return err
		}
		received2 <- m
		return nil
	})

	// Broadcast until both clients receive the message, under a deadline. An
	// early attempt can miss a client that is not yet in the server's conn
	// set or has no handler registered yet; each retry re-snapshots the set.
	var msg1, msg2 string
	deadline := time.Now().Add(2 * time.Second)
	for received1 != nil || received2 != nil {
		if err := srv.Broadcast("announcement", "Hello, everyone!"); err != nil {
			t.Fatalf("Failed to broadcast: %v", err)
		}

		select {
		case msg := <-received1:
			msg1 = msg
			received1 = nil
		case <-time.After(10 * time.Millisecond):
		}

		select {
		case msg := <-received2:
			msg2 = msg
			received2 = nil
		case <-time.After(10 * time.Millisecond):
		}

		if time.Now().After(deadline) {
			t.Fatal("Timeout waiting for clients to receive broadcast")
		}
	}

	if msg1 != "Hello, everyone!" {
		t.Errorf("Client1 expected 'Hello, everyone!', got '%s'", msg1)
	}
	if msg2 != "Hello, everyone!" {
		t.Errorf("Client2 expected 'Hello, everyone!', got '%s'", msg2)
	}
}

// TestServerConnection tests if a client can connect to the server.
func TestServerConnection(t *testing.T) {
	socketPath := filepath.Join(shortSocketDir(t), "t.sock")

	cfg := goconduit.DefaultServerConfig(socketPath)
	cfg.Logger = slog.New(slog.DiscardHandler)
	s := server.NewServer(cfg)

	if err := s.Start(); err != nil {
		t.Fatalf("Failed to start server: %v", err)
	}
	defer s.Stop()

	conn, err := net.Dial("unix", socketPath)
	if err != nil {
		t.Fatalf("Failed to connect to server: %v", err)
	}
	conn.Close() // close the connection immediately

	// If we reached here, the server accepted the connection.
}

// TestStartRefusesLiveServerSocket pins the no-hijack contract: a second
// server started on a live server's socket path must fail with ErrSocketInUse
// and leave the running server intact and functional.
func TestStartRefusesLiveServerSocket(t *testing.T) {
	socketPath := filepath.Join(shortSocketDir(t), "t.sock")

	serverCfgA := goconduit.DefaultServerConfig(socketPath)
	serverCfgA.Logger = slog.New(slog.DiscardHandler)
	srvA := server.NewServer(serverCfgA)
	srvA.Handle("echo", func(conn *server.Connection, msg *goconduit.Message) error {
		var payload string
		if err := msg.UnmarshalPayload(&payload); err != nil {
			return err
		}
		return conn.Send("echo_response", payload+"_response")
	})
	if err := srvA.Start(); err != nil {
		t.Fatalf("Server A failed to start: %v", err)
	}
	defer srvA.Stop()

	// Server B targets the same path while A is live. Its Start must refuse,
	// not silently delete A's socket file and take over the path.
	serverCfgB := goconduit.DefaultServerConfig(socketPath)
	serverCfgB.Logger = slog.New(slog.DiscardHandler)
	srvB := server.NewServer(serverCfgB)
	if err := srvB.Start(); !errors.Is(err, server.ErrSocketInUse) {
		t.Fatalf("Expected ErrSocketInUse from Start on a live server's path, got: %v", err)
	}
	srvB.Stop()

	// A must still be functional after B's refused start.
	clientCfg := goconduit.DefaultClientConfig(socketPath)
	clientCfg.Logger = slog.New(slog.DiscardHandler)
	c := client.NewClient(clientCfg)

	received := make(chan string, 1)
	c.Handle("echo_response", func(_ *client.Client, msg *goconduit.Message) error {
		var resp string
		if err := msg.UnmarshalPayload(&resp); err != nil {
			return err
		}
		received <- resp
		return nil
	})

	if err := c.Connect(); err != nil {
		t.Fatalf("Client failed to connect to server A after B's refused start: %v", err)
	}
	defer c.Close()

	if err := c.Send("echo", "hello"); err != nil {
		t.Fatalf("Failed to send message to server A: %v", err)
	}

	select {
	case resp := <-received:
		if resp != "hello_response" {
			t.Errorf("Expected 'hello_response', got '%s'", resp)
		}
	case <-time.After(time.Second):
		t.Error("Timeout waiting for response from server A")
	}
}

// TestStartRecoversStaleSocketFile pins the stale-socket recovery contract:
// a socket file left behind by a crashed previous run must not prevent a new
// server from binding the path and serving clients.
func TestStartRecoversStaleSocketFile(t *testing.T) {
	socketPath := filepath.Join(shortSocketDir(t), "t.sock")

	// Dead socket fixture. A naive Listen+Close unlinks the file on BOTH
	// platforms, so disable unlink-on-close first (type assertion is
	// mandatory) and pin the leftover file on disk.
	l, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatalf("Failed to create dead socket fixture: %v", err)
	}
	ul, ok := l.(*net.UnixListener)
	if !ok {
		l.Close()
		t.Fatalf("Expected *net.UnixListener, got %T", l)
	}
	ul.SetUnlinkOnClose(false)
	ul.Close()

	if _, err := os.Stat(socketPath); err != nil {
		t.Fatalf("Stale socket fixture missing after close: %v", err)
	}

	cfg := goconduit.DefaultServerConfig(socketPath)
	cfg.Logger = slog.New(slog.DiscardHandler)
	s := server.NewServer(cfg)
	s.Handle("echo", func(conn *server.Connection, msg *goconduit.Message) error {
		var payload string
		if err := msg.UnmarshalPayload(&payload); err != nil {
			return err
		}
		return conn.Send("echo_response", payload+"_response")
	})
	if err := s.Start(); err != nil {
		t.Fatalf("Start on stale socket path failed: %v", err)
	}
	defer s.Stop()

	clientCfg := goconduit.DefaultClientConfig(socketPath)
	clientCfg.Logger = slog.New(slog.DiscardHandler)
	c := client.NewClient(clientCfg)

	received := make(chan string, 1)
	c.Handle("echo_response", func(_ *client.Client, msg *goconduit.Message) error {
		var resp string
		if err := msg.UnmarshalPayload(&resp); err != nil {
			return err
		}
		received <- resp
		return nil
	})

	if err := c.Connect(); err != nil {
		t.Fatalf("Client failed to connect to recovered server: %v", err)
	}
	defer c.Close()

	if err := c.Send("echo", "hello"); err != nil {
		t.Fatalf("Failed to send message to recovered server: %v", err)
	}

	select {
	case resp := <-received:
		if resp != "hello_response" {
			t.Errorf("Expected 'hello_response', got '%s'", resp)
		}
	case <-time.After(time.Second):
		t.Error("Timeout waiting for response from recovered server")
	}
}

// TestStartAfterStopRefused pins the Start-after-Stop contract: a server
// that has been stopped must refuse to start again with ErrServerStopped,
// not silently re-listen on the socket path.
func TestStartAfterStopRefused(t *testing.T) {
	socketPath := filepath.Join(shortSocketDir(t), "t.sock")

	cfg := goconduit.DefaultServerConfig(socketPath)
	cfg.Logger = slog.New(slog.DiscardHandler)
	s := server.NewServer(cfg)

	if err := s.Start(); err != nil {
		t.Fatalf("Failed to start server: %v", err)
	}
	if err := s.Stop(); err != nil {
		t.Fatalf("Failed to stop server: %v", err)
	}

	if err := s.Start(); !errors.Is(err, server.ErrServerStopped) {
		t.Fatalf("Expected ErrServerStopped from Start after Stop, got: %v", err)
	}
}

// TestServerUnsupportedMessageType tests that the server logs a warning when it receives a message type without a handler.
func TestServerUnsupportedMessageType(t *testing.T) {
	socketPath := filepath.Join(shortSocketDir(t), "t.sock")

	cfg := goconduit.DefaultServerConfig(socketPath)
	cfg.Logger = slog.New(slog.DiscardHandler) // silent for tests
	s := server.NewServer(cfg)

	if err := s.Start(); err != nil {
		t.Fatalf("Failed to start server: %v", err)
	}
	defer s.Stop()

	// Connect to the server manually
	conn, err := net.Dial("unix", socketPath)
	if err != nil {
		t.Fatalf("Failed to connect to server: %v", err)
	}
	defer conn.Close()

	// Send a message type with no handler
	msg, err := goconduit.NewMessage("unknown_type", "test")
	if err != nil {
		t.Fatalf("Failed to create message: %v", err)
	}

	if err := json.NewEncoder(conn).Encode(msg); err != nil {
		t.Fatalf("Failed to send message to server: %v", err)
	}

	// There's no direct assertion here since we rely on logging.
	// In a more advanced setup, you could provide a custom logger to check for expected warnings.
}

// TestConnectionIDsUnique pins the collision-safe connection ID contract:
// IDs handed out within one process are pairwise unique and carry the conn_
// prefix (regression: the previous UnixNano-based IDs could collide for
// connections accepted within the same clock tick).
func TestConnectionIDsUnique(t *testing.T) {
	socketPath := filepath.Join(shortSocketDir(t), "t.sock")

	cfg := goconduit.DefaultServerConfig(socketPath)
	cfg.Logger = slog.New(slog.DiscardHandler)
	s := server.NewServer(cfg)

	const count = 50
	ids := make(chan string, count)
	s.Handle("ping", func(conn *server.Connection, _ *goconduit.Message) error {
		ids <- conn.ID()
		return nil
	})

	if err := s.Start(); err != nil {
		t.Fatalf("Failed to start server: %v", err)
	}
	defer s.Stop()

	conns := make([]net.Conn, 0, count)
	defer func() {
		for _, c := range conns {
			c.Close()
		}
	}()

	msg, err := goconduit.NewMessage("ping", "hi")
	if err != nil {
		t.Fatalf("Failed to create message: %v", err)
	}
	for i := 0; i < count; i++ {
		c, err := net.Dial("unix", socketPath)
		if err != nil {
			t.Fatalf("Failed to connect client %d: %v", i, err)
		}
		conns = append(conns, c)
		if err := json.NewEncoder(c).Encode(msg); err != nil {
			t.Fatalf("Failed to send on client %d: %v", i, err)
		}
	}

	seen := make(map[string]struct{}, count)
	for i := 0; i < count; i++ {
		select {
		case id := <-ids:
			if !strings.HasPrefix(id, "conn_") {
				t.Errorf("Connection ID %q missing conn_ prefix", id)
			}
			if _, dup := seen[id]; dup {
				t.Errorf("Duplicate connection ID %q", id)
			}
			seen[id] = struct{}{}
		case <-time.After(2 * time.Second):
			t.Fatalf("Timeout waiting for connection ID %d of %d", i+1, count)
		}
	}
	if len(seen) != count {
		t.Fatalf("Expected %d unique connection IDs, got %d", count, len(seen))
	}
}
