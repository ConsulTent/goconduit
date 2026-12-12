package test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ConsulTent/goconduit"
	"github.com/ConsulTent/goconduit/client"
	"github.com/ConsulTent/goconduit/server"
)

// newStreamPair starts a connected server/client pair with silenced logging
// and the given StreamChunkSize (<= 0 leaves the default).
func newStreamPair(t *testing.T, chunkSize int) (*server.Server, *client.Client) {
	t.Helper()
	srvCfg := goconduit.DefaultServerConfig(filepath.Join(shortSocketDir(t), "t.sock"))
	srvCfg.Logger = slog.New(slog.DiscardHandler)
	if chunkSize > 0 {
		srvCfg.StreamChunkSize = chunkSize
	}
	srv := server.NewServer(srvCfg)
	if err := srv.Start(); err != nil {
		t.Fatalf("server start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop() })

	cliCfg := goconduit.DefaultClientConfig(srvCfg.SocketPath)
	cliCfg.Logger = slog.New(slog.DiscardHandler)
	cli := client.NewClient(cliCfg)
	if err := cli.Connect(); err != nil {
		t.Fatalf("client connect: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return srv, cli
}

// parkedStream registers a stream handler whose reader blocks until the
// returned release func is called; started closes when the handler has run.
func parkedStream(t *testing.T, srv *server.Server, msgType string) (started <-chan struct{}, release func()) {
	t.Helper()
	pr, pw := io.Pipe()
	startedC := make(chan struct{})
	var once sync.Once
	srv.HandleStream(msgType, func(_ *server.Connection, _ *goconduit.Message) (io.Reader, any, error) {
		once.Do(func() { close(startedC) })
		return pr, nil, nil
	})
	return startedC, func() { _ = pw.Close() }
}

// failingReader yields data once, then a fixed error.
type failingReader struct {
	data string
	off  int
	err  error
}

func (r *failingReader) Read(p []byte) (int, error) {
	if r.off < len(r.data) {
		n := copy(p, r.data[r.off:])
		r.off += n
		return n, nil
	}
	return 0, r.err
}

func TestStreamCallRoundTrip(t *testing.T) {
	srv, cli := newStreamPair(t, 4)
	payload := "0123456789abcdef" // 16 bytes -> 4 chunks of 4
	srv.HandleStream("fetch", func(_ *server.Connection, _ *goconduit.Message) (io.Reader, any, error) {
		return strings.NewReader(payload), map[string]int{"total": len(payload)}, nil
	})

	var buf bytes.Buffer
	trailer, err := cli.StreamCall(context.Background(), "fetch", nil, &buf)
	if err != nil {
		t.Fatalf("StreamCall: %v", err)
	}
	if buf.String() != payload {
		t.Fatalf("w = %q, want %q", buf.String(), payload)
	}
	var tr map[string]int
	if err := trailer.UnmarshalPayload(&tr); err != nil {
		t.Fatalf("trailer decode: %v", err)
	}
	if tr["total"] != len(payload) {
		t.Fatalf("trailer total = %d, want %d", tr["total"], len(payload))
	}
}

func TestStreamCallZeroLength(t *testing.T) {
	srv, cli := newStreamPair(t, 0)
	srv.HandleStream("empty", func(_ *server.Connection, _ *goconduit.Message) (io.Reader, any, error) {
		return strings.NewReader(""), "ok", nil
	})

	var buf bytes.Buffer
	trailer, err := cli.StreamCall(context.Background(), "empty", nil, &buf)
	if err != nil {
		t.Fatalf("StreamCall: %v", err)
	}
	if buf.Len() != 0 {
		t.Fatalf("w = %q, want empty", buf.String())
	}
	if trailer == nil {
		t.Fatal("trailer message is nil")
	}
}

func TestStreamCallMidStreamError(t *testing.T) {
	srv, cli := newStreamPair(t, 4)
	srv.HandleStream("partial", func(_ *server.Connection, _ *goconduit.Message) (io.Reader, any, error) {
		return &failingReader{data: "partial-", err: errors.New("zip: short read")}, nil, nil
	})

	var buf bytes.Buffer
	_, err := cli.StreamCall(context.Background(), "partial", nil, &buf)
	if !errors.Is(err, client.ErrStreamFailed) {
		t.Fatalf("err = %v, want ErrStreamFailed", err)
	}
	if !strings.Contains(err.Error(), "zip: short read") {
		t.Fatalf("err = %v, want the producer's message", err)
	}
	if buf.String() != "partial-" {
		t.Fatalf("w = %q, want %q", buf.String(), "partial-")
	}
}

func TestStreamCallHandlerErrorBeforePump(t *testing.T) {
	srv, cli := newStreamPair(t, 0)
	srv.HandleStream("boom", func(_ *server.Connection, _ *goconduit.Message) (io.Reader, any, error) {
		return nil, nil, errors.New("boom reason")
	})

	var buf bytes.Buffer
	_, err := cli.StreamCall(context.Background(), "boom", nil, &buf)
	if !errors.Is(err, client.ErrStreamFailed) {
		t.Fatalf("err = %v, want ErrStreamFailed", err)
	}
	if !strings.Contains(err.Error(), "boom reason") {
		t.Fatalf("err = %v, want the producer's message", err)
	}
	if buf.Len() != 0 {
		t.Fatalf("w = %q, want empty", buf.String())
	}
}

func TestStreamCallLargeMultiChunk(t *testing.T) {
	srv, cli := newStreamPair(t, 64*1024)
	data := make([]byte, 1<<20)
	for i := range data {
		data[i] = byte(i % 251)
	}
	srv.HandleStream("big", func(_ *server.Connection, _ *goconduit.Message) (io.Reader, any, error) {
		return bytes.NewReader(data), nil, nil
	})

	var buf bytes.Buffer
	if _, err := cli.StreamCall(context.Background(), "big", nil, &buf); err != nil {
		t.Fatalf("StreamCall: %v", err)
	}
	want := sha256.Sum256(data)
	got := sha256.Sum256(buf.Bytes())
	if got != want {
		t.Fatalf("reassembled bytes hash mismatch: got %x, want %x", got, want)
	}
}

func TestStreamCallOutOfOrderSeqRejected(t *testing.T) {
	srv, cli := newStreamPair(t, 0)
	// A plain Handle (no HandleStream) crafts the violating wire: seq 1
	// arrives when the verifier expects 0, followed by a trailer.
	srv.Handle("craft", func(conn *server.Connection, _ *goconduit.Message) error {
		if err := conn.Send("craft.chunk", goconduit.StreamChunk{Seq: 1, Base64: base64.StdEncoding.EncodeToString([]byte("late"))}); err != nil {
			return err
		}
		return conn.Send("craft.done", map[string]string{"note": "never"})
	})

	var buf bytes.Buffer
	_, err := cli.StreamCall(context.Background(), "craft", nil, &buf)
	if err == nil {
		t.Fatal("want a protocol error for the out-of-order seq, got nil")
	}
	if buf.Len() != 0 {
		t.Fatalf("w = %q, want empty", buf.String())
	}
}

func TestStreamCallSecondCallInFlight(t *testing.T) {
	srv, cli := newStreamPair(t, 0)
	started, release := parkedStream(t, srv, "slow")

	type callResult struct {
		trailer *goconduit.Message
		err     error
	}
	first := make(chan callResult, 1)
	go func() {
		var buf bytes.Buffer
		trailer, err := cli.StreamCall(context.Background(), "slow", nil, &buf)
		first <- callResult{trailer, err}
	}()
	<-started

	var buf2 bytes.Buffer
	if _, err := cli.StreamCall(context.Background(), "slow", nil, &buf2); !errors.Is(err, client.ErrStreamInFlight) {
		t.Fatalf("second call err = %v, want ErrStreamInFlight", err)
	}

	release()
	select {
	case res := <-first:
		if res.err != nil {
			t.Fatalf("first stream: %v", res.err)
		}
		if res.trailer == nil {
			t.Fatal("first stream trailer is nil")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first stream did not complete after release")
	}
}

func TestStreamCallContextCanceled(t *testing.T) {
	srv, cli := newStreamPair(t, 0)
	srv.Handle("ping", func(conn *server.Connection, _ *goconduit.Message) error {
		return conn.Send("pong", nil)
	})
	started, release := parkedStream(t, srv, "slow")

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		var buf bytes.Buffer
		_, err := cli.StreamCall(ctx, "slow", nil, &buf)
		errCh <- err
	}()
	<-started
	cancel()
	if err := <-errCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}

	// The server's read goroutine is still inside the pump; end the stream
	// on the server before asserting the client is healthy again.
	release()

	done := make(chan error, 1)
	cli.Handle("pong", func(_ *client.Client, _ *goconduit.Message) error {
		done <- nil
		return nil
	})
	if err := cli.Send("ping", nil); err != nil {
		t.Fatalf("Send after cancel: %v", err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("ordinary round trip after cancel did not complete")
	}
}

func TestStreamCallDisconnectMidStream(t *testing.T) {
	// The default Reconnect: true is load-bearing here: the ticker arm
	// fires only when the read loop clears the tracked conn; with
	// Reconnect: false this test would hang, not flake.
	srv, cli := newStreamPair(t, 0)
	started, release := parkedStream(t, srv, "slow")

	errCh := make(chan error, 1)
	go func() {
		var buf bytes.Buffer
		_, err := cli.StreamCall(context.Background(), "slow", nil, &buf)
		errCh <- err
	}()
	<-started
	_ = srv.Stop()

	if err := <-errCh; !errors.Is(err, client.ErrNotConnected) {
		t.Fatalf("err = %v, want ErrNotConnected", err)
	}
	release()
	if err := cli.Close(); err != nil {
		t.Fatalf("client close after disconnect: %v", err)
	}
}

func TestStreamCallClientCloseMidStream(t *testing.T) {
	srv, cli := newStreamPair(t, 0)
	started, release := parkedStream(t, srv, "slow")

	errCh := make(chan error, 1)
	go func() {
		var buf bytes.Buffer
		_, err := cli.StreamCall(context.Background(), "slow", nil, &buf)
		errCh <- err
	}()
	<-started
	if err := cli.Close(); err != nil {
		t.Fatalf("client close: %v", err)
	}
	if err := <-errCh; !errors.Is(err, client.ErrClientClosed) {
		t.Fatalf("err = %v, want ErrClientClosed", err)
	}
	release()
}

func TestStreamChunkSizeClamped(t *testing.T) {
	// StreamChunkSize absurdly large (the whole budget) with the SAME
	// MaxMessageSize on client and server: the clamp reads only the server
	// config, so the encoded chunk must still fit the shared budget.
	srv, cli := newStreamPair(t, 32*1024*1024)
	data := make([]byte, 10*1024)
	for i := range data {
		data[i] = byte(255 - i%256)
	}
	srv.HandleStream("clamped", func(_ *server.Connection, _ *goconduit.Message) (io.Reader, any, error) {
		return bytes.NewReader(data), nil, nil
	})

	var buf bytes.Buffer
	if _, err := cli.StreamCall(context.Background(), "clamped", nil, &buf); err != nil {
		t.Fatalf("StreamCall: %v", err)
	}
	if !bytes.Equal(buf.Bytes(), data) {
		t.Fatalf("reassembled %d bytes, want %d identical bytes", buf.Len(), len(data))
	}
}

func TestStreamInterleavedWithOrdinaryMessages(t *testing.T) {
	srv, cli := newStreamPair(t, 4)
	srv.HandleStream("fetch", func(_ *server.Connection, _ *goconduit.Message) (io.Reader, any, error) {
		return strings.NewReader("payload"), nil, nil
	})
	srv.Handle("echo", func(conn *server.Connection, msg *goconduit.Message) error {
		var s string
		if err := msg.UnmarshalPayload(&s); err != nil {
			return err
		}
		return conn.Send("echo", "echo:"+s)
	})

	var buf bytes.Buffer
	if _, err := cli.StreamCall(context.Background(), "fetch", nil, &buf); err != nil {
		t.Fatalf("StreamCall: %v", err)
	}

	reply := make(chan string, 1)
	cli.Handle("echo", func(_ *client.Client, msg *goconduit.Message) error {
		var s string
		if err := msg.UnmarshalPayload(&s); err != nil {
			return err
		}
		reply <- s
		return nil
	})
	if err := cli.Send("echo", "hi"); err != nil {
		t.Fatalf("Send after stream: %v", err)
	}
	select {
	case got := <-reply:
		if got != "echo:hi" {
			t.Fatalf("echo = %q, want %q", got, "echo:hi")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("ordinary round trip after the stream did not complete")
	}
}
