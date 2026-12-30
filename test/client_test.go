package test

import (
	"errors"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ConsulTent/goconduit"
	"github.com/ConsulTent/goconduit/client"
	"github.com/ConsulTent/goconduit/server"
)

// TestClientServerInteraction tests a simple interaction between client and server.
func TestClientServerInteraction(t *testing.T) {
	socketPath := filepath.Join(shortSocketDir(t), "t.sock")

	serverCfg := goconduit.DefaultServerConfig(socketPath)
	serverCfg.Logger = slog.New(slog.DiscardHandler) // silent for test
	srv := server.NewServer(serverCfg)

	// server handler echoes back messages of type "echo"
	srv.Handle("echo", func(conn *server.Connection, msg *goconduit.Message) error {
		var payload string
		if err := msg.UnmarshalPayload(&payload); err != nil {
			return err
		}
		return conn.Send("echo_response", payload+"_response")
	})

	if err := srv.Start(); err != nil {
		t.Fatalf("Failed to start server: %v", err)
	}
	defer srv.Stop()

	clientCfg := goconduit.DefaultClientConfig(socketPath)
	clientCfg.Logger = slog.New(slog.DiscardHandler) // silent for test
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
		t.Fatalf("Client failed to connect: %v", err)
	}
	defer c.Close()

	// Send a message
	if err := c.Send("echo", "hello"); err != nil {
		t.Fatalf("Failed to send message: %v", err)
	}

	select {
	case resp := <-received:
		if resp != "hello_response" {
			t.Errorf("Expected 'hello_response', got '%s'", resp)
		}
	case <-time.After(time.Second):
		t.Error("Timeout waiting for response")
	}
}

// TestClientNotConnected ensures sending before connecting returns an error.
func TestClientNotConnected(t *testing.T) {
	cfg := goconduit.DefaultClientConfig("/tmp/does_not_exist.sock")
	cfg.Logger = slog.New(slog.DiscardHandler)
	c := client.NewClient(cfg)

	if err := c.Send("test", "payload"); err == nil {
		t.Error("Expected error when sending on not connected client, got none")
	}
}

// TestClientReconnect tests that the client reconnects automatically if Reconnect is enabled.
func TestClientReconnect(t *testing.T) {
	socketPath := filepath.Join(shortSocketDir(t), "t.sock")

	serverCfg := goconduit.DefaultServerConfig(socketPath)
	serverCfg.Logger = slog.New(slog.DiscardHandler)
	srv := server.NewServer(serverCfg)

	srv.Handle("test", func(conn *server.Connection, msg *goconduit.Message) error {
		return conn.Send("test_response", "ok")
	})

	if err := srv.Start(); err != nil {
		t.Fatalf("Failed to start server: %v", err)
	}

	clientCfg := goconduit.DefaultClientConfig(socketPath)
	clientCfg.Logger = slog.New(slog.DiscardHandler)
	clientCfg.Reconnect = true
	clientCfg.ReconnectDelay = 100 * time.Millisecond
	c := client.NewClient(clientCfg)

	received := make(chan string, 1)
	c.Handle("test_response", func(_ *client.Client, msg *goconduit.Message) error {
		var resp string
		if err := msg.UnmarshalPayload(&resp); err != nil {
			return err
		}
		received <- resp
		return nil
	})

	// Connect the client
	if err := c.Connect(); err != nil {
		t.Fatalf("Client failed to connect: %v", err)
	}

	// Close the server to force a client disconnect
	if err := srv.Stop(); err != nil {
		t.Fatalf("Failed to stop server: %v", err)
	}

	// Phase 1: wait (bounded) for the client to notice the drop before
	// restarting the server, so the poll below can't pass on the old conn.
	deadline := time.Now().Add(2 * time.Second)
	for c.IsConnected() {
		if time.Now().After(deadline) {
			t.Fatal("Client still connected after server stopped")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Restart the server to simulate server coming back online
	srv = server.NewServer(serverCfg)
	srv.Handle("test", func(conn *server.Connection, msg *goconduit.Message) error {
		return conn.Send("test_response", "ok_reconnected")
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("Failed to start server again: %v", err)
	}
	defer srv.Stop()

	// Phase 2: wait (bounded) for the automatic reconnection before sending.
	deadline = time.Now().Add(2 * time.Second)
	for !c.IsConnected() {
		if time.Now().After(deadline) {
			t.Fatal("Client failed to reconnect after server restart")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Send a message again
	if err := c.Send("test", "ping"); err != nil {
		t.Fatalf("Failed to send message after reconnection: %v", err)
	}

	select {
	case resp := <-received:
		if resp != "ok_reconnected" {
			t.Errorf("Expected 'ok_reconnected', got '%s'", resp)
		}
	case <-time.After(time.Second):
		t.Error("Timeout waiting for response after reconnection")
	}

	c.Close()
}

// TestConnectionLimitsArePerMessage checks that ReadTimeout and MaxMessageSize apply per message:
//  1. An idle connection outlives ReadTimeout.
//  2. Messages may add up to more than MaxMessageSize.
//  3. A message too big for one decoder read, but under the limit, gets through.
//  4. A message over MaxMessageSize is rejected.
func TestConnectionLimitsArePerMessage(t *testing.T) {
	socketPath := filepath.Join(shortSocketDir(t), "t.sock")

	serverCfg := goconduit.DefaultServerConfig(socketPath)
	serverCfg.Logger = slog.New(slog.DiscardHandler)
	serverCfg.ReadTimeout = 100 * time.Millisecond
	serverCfg.MaxMessageSize = 16 * 1024
	srv := server.NewServer(serverCfg)

	srv.Handle("echo", func(conn *server.Connection, msg *goconduit.Message) error {
		var payload string
		if err := msg.UnmarshalPayload(&payload); err != nil {
			return err
		}
		return conn.Send("echo_response", payload)
	})

	if err := srv.Start(); err != nil {
		t.Fatalf("Failed to start server: %v", err)
	}
	defer srv.Stop()

	clientCfg := goconduit.DefaultClientConfig(socketPath)
	clientCfg.Logger = slog.New(slog.DiscardHandler)
	clientCfg.ReadTimeout = 100 * time.Millisecond
	clientCfg.MaxMessageSize = 16 * 1024
	clientCfg.Reconnect = false // a dropped connection must fail the test, not be reconnected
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
		t.Fatalf("Client failed to connect: %v", err)
	}
	defer c.Close()

	// 1. Idle for 3x ReadTimeout
	time.Sleep(300 * time.Millisecond)

	// 2. ~23KB of small messages. 3. One 15KB message that needs several reads.
	var payloads []string
	for i := 0; i < 100; i++ {
		payloads = append(payloads, strings.Repeat("x", 200))
	}
	payloads = append(payloads, strings.Repeat("y", 15000))

	for i, payload := range payloads {
		if err := c.Send("echo", payload); err != nil {
			t.Fatalf("Failed to send message %d: %v", i, err)
		}
		select {
		case resp := <-received:
			if resp != payload {
				t.Fatalf("Unexpected response to message %d", i)
			}
		case <-time.After(time.Second):
			t.Fatalf("Timeout waiting for response to message %d", i)
		}
	}

	// 4. Over MaxMessageSize: must be rejected. The write itself may fail: the
	// server ends the connection after reading MaxMessageSize bytes, and where
	// the socket buffers hold less than the message (macOS gives Unix sockets
	// 8 KiB) the rest of the write breaks. A failed write is the documented
	// outcome; a send that fails for any other reason is not.
	if err := c.Send("echo", strings.Repeat("z", 20000)); err != nil {
		var opErr *net.OpError
		if !errors.As(err, &opErr) || opErr.Op != "write" {
			t.Fatalf("Unexpected error sending oversized message: %v", err)
		}
	}
	select {
	case <-received:
		t.Error("Message over MaxMessageSize was accepted")
	case <-time.After(300 * time.Millisecond):
	}
}

// TestConfigFrozenAtConstruction pins the freeze contract: mutating a
// ServerConfig/ClientConfig after it has been passed to NewServer/NewClient
// must not affect the constructed server or client.
func TestConfigFrozenAtConstruction(t *testing.T) {
	socketPath := filepath.Join(shortSocketDir(t), "t.sock")

	serverCfg := goconduit.DefaultServerConfig(socketPath)
	serverCfg.Logger = slog.New(slog.DiscardHandler)
	serverCfg.MaxMessageSize = 16 * 1024

	clientCfg := goconduit.DefaultClientConfig(socketPath)
	clientCfg.Logger = slog.New(slog.DiscardHandler)
	clientCfg.MaxMessageSize = 16 * 1024
	clientCfg.Reconnect = false // a dropped connection must fail the test, not be reconnected

	srv := server.NewServer(serverCfg)
	srv.Handle("echo", func(conn *server.Connection, msg *goconduit.Message) error {
		var payload string
		if err := msg.UnmarshalPayload(&payload); err != nil {
			return err
		}
		return conn.Send("echo_response", payload)
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("Failed to start server: %v", err)
	}
	defer srv.Stop()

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
		t.Fatalf("Client failed to connect: %v", err)
	}
	defer c.Close()

	// Construction freeze point passed: mutate both configs post-construction.
	serverCfg.MaxMessageSize = 16
	clientCfg.MaxMessageSize = 16

	payload := strings.Repeat("x", 15*1024)
	if err := c.Send("echo", payload); err != nil {
		t.Fatalf("Failed to send 15KB message: %v", err)
	}

	select {
	case resp := <-received:
		if resp != payload {
			t.Errorf("Unexpected echo response length: got %d bytes, want %d", len(resp), len(payload))
		}
	case <-time.After(2 * time.Second):
		t.Error("Timeout waiting for echo of 15KB message: config mutated after construction took effect")
	}
}
