// Package client dials a server built with the server package, sends typed
// JSON messages, dispatches incoming messages to handlers by type, and
// reconnects by default when the connection is lost. StreamCall adds a
// synchronous request-stream-reply exchange on the same wire.
package client

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/ConsulTent/goconduit"
)

// ErrNotConnected is returned by Send before Connect succeeds, during a
// reconnect attempt, or after Close. Send tests whether a connection is
// tracked, not whether it is live: with Reconnect off, a dropped connection
// is never cleared and Send attempts the write. StreamCall returns it when
// no connection is tracked at call time, or when the connection carrying
// the request dies mid-stream.
var ErrNotConnected = errors.New("client not connected to server")

// ErrClientClosed is returned by Connect and ConnectWithRetry once the client
// has been closed, and by StreamCall when the client is closed mid-stream.
var ErrClientClosed = errors.New("client is closed")

// ErrStreamFailed is returned by StreamCall when the producer failed
// mid-stream. The StreamError message rides the wrapped error's text.
var ErrStreamFailed = errors.New("stream failed on the server")

// ErrStreamInFlight is returned by StreamCall when a stream is already
// waiting on this client (one in-flight stream per client, contract 13).
var ErrStreamInFlight = errors.New("a stream is already in flight on this client")

// Handler is a function type that handles incoming messages of a specific type.
//
// Handlers run synchronously on the connection's read goroutine, so a handler
// that blocks delays every later message on that connection. A handler's error
// is logged and the connection stays open.
type Handler func(*Client, *goconduit.Message) error

// Client represents a Unix domain socket client. It supports sending and receiving
// JSON-encoded messages and optionally reconnecting on connection loss.
type Client struct {
	config    *goconduit.ClientConfig
	logger    *slog.Logger
	conn      net.Conn
	handlers  map[string]Handler
	mu        sync.RWMutex
	done      chan struct{}
	closeOnce sync.Once
	// serializes writes on conn; Close does not take it — a close mid-Encode surfaces as a write error
	writeMu sync.Mutex
	// one in-flight stream per client (contract 13)
	streamMu sync.Mutex
}

// NewClient creates a new Unix domain socket client with the given configuration.
//
// Panics if config is nil. The returned client is not connected yet.
// Use Connect() or ConnectWithRetry() to establish a connection.
func NewClient(config *goconduit.ClientConfig) *Client {
	if config == nil {
		panic("config cannot be nil")
	}
	logger := config.Logger
	if config.Logger == nil {
		logger = slog.Default()
	}
	// Freeze the config: later mutations of the caller's struct must not
	// affect this client (the read loop reads it per message).
	cfg := *config
	return &Client{
		config:   &cfg,
		logger:   logger,
		handlers: make(map[string]Handler),
		done:     make(chan struct{}),
	}
}

// Connect attempts to establish a connection to the Unix domain socket server.
// It returns an error if the connection fails.
//
// Once connected, the client starts a background goroutine to listen for incoming messages.
func (c *Client) Connect() error {
	if c.IsClosed() {
		return ErrClientClosed
	}

	// Dial outside any lock: net.Dial can block for the full connect
	// timeout and must not serialize other client operations.
	conn, err := net.Dial("unix", c.config.SocketPath)
	if err != nil {
		return fmt.Errorf("failed to connect to server: %w", err)
	}

	// exactly one live conn survives whichever goroutine wins the lock
	c.mu.Lock()
	if c.IsClosed() {
		c.mu.Unlock()
		conn.Close()
		return ErrClientClosed
	}
	if c.conn != nil {
		// A concurrent Connect won: the tracked conn stays live, this
		// fresh conn is closed instead of leaked.
		c.mu.Unlock()
		conn.Close()
		return nil
	}
	c.conn = conn
	c.mu.Unlock()

	c.logger.Info("connected to server", "path", c.config.SocketPath)

	go c.handleMessages(conn)
	return nil
}

// ConnectWithRetry continuously attempts to connect until successful if Reconnect is true.
// If Reconnect is false, it behaves like Connect.
//
// This method blocks until a connection is established or the client is closed.
func (c *Client) ConnectWithRetry() error {
	for {
		if err := c.Connect(); err == nil {
			return nil
		} else if !c.config.Reconnect {
			return err
		}

		c.logger.Warn("failed to connect, retrying", "delay", c.config.ReconnectDelay)
		select {
		case <-c.done:
			return ErrClientClosed
		case <-time.After(c.config.ReconnectDelay):
			// retry
		}
	}
}

// Close closes the client connection and stops all background operations.
// Subsequent calls to Close are no-ops.
func (c *Client) Close() error {
	var err error
	c.closeOnce.Do(func() {
		close(c.done)
		c.mu.Lock()
		if c.conn != nil {
			err = c.conn.Close()
			c.conn = nil
		}
		c.mu.Unlock()
		c.logger.Info("client closed")
	})
	return err
}

// Handle registers a handler for a given message type.
// Handlers should be registered before connecting.
func (c *Client) Handle(msgType string, handler Handler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.handlers[msgType] = handler
}

// Send sends a message to the server with the given type and payload.
// Returns ErrNotConnected if the client is not currently connected.
func (c *Client) Send(msgType string, payload interface{}) error {
	c.mu.RLock()
	conn := c.conn
	c.mu.RUnlock()
	if conn == nil {
		return ErrNotConnected
	}

	msg, err := goconduit.NewMessage(msgType, payload)
	if err != nil {
		return fmt.Errorf("failed to create message: %w", err)
	}

	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if c.config.WriteTimeout > 0 {
		conn.SetWriteDeadline(time.Now().Add(c.config.WriteTimeout))
	}

	if err := json.NewEncoder(conn).Encode(msg); err != nil {
		return fmt.Errorf("failed to send message: %w", err)
	}

	return nil
}

func (c *Client) handleMessages(conn net.Conn) {
	defer func() {
		if c.config.Reconnect && !c.IsClosed() {
			c.logger.Info("connection lost, attempting to reconnect")
			c.mu.Lock()
			c.conn = nil
			c.mu.Unlock()
			if err := c.ConnectWithRetry(); err != nil {
				c.logger.Error("failed to reconnect", "err", err)
			}
		}
	}()

	limited := &io.LimitedReader{R: conn, N: c.config.MaxMessageSize}
	decoder := json.NewDecoder(limited)

	for {
		if c.IsClosed() {
			return
		}

		// Per-message limits:
		//  1. Reset the MaxMessageSize budget.
		//  2. Block in More, with no deadline, until a message starts (idle conns stay open).
		//  3. Give the rest of the message ReadTimeout.
		// If More fails, Decode returns the same error.
		limited.N = c.config.MaxMessageSize
		conn.SetReadDeadline(time.Time{})
		decoder.More()
		if c.config.ReadTimeout > 0 {
			conn.SetReadDeadline(time.Now().Add(c.config.ReadTimeout))
		}

		var msg goconduit.Message
		if err := decoder.Decode(&msg); err != nil {
			if err != io.EOF && !c.IsClosed() {
				c.logger.Error("failed to decode message", "err", err)
			}
			return
		}

		c.mu.RLock()
		handler, exists := c.handlers[msg.Type]
		c.mu.RUnlock()

		if !exists {
			c.logger.Warn("no handler for message type", "type", msg.Type)
			continue
		}

		if err := handler(c, &msg); err != nil {
			c.logger.Error("handler error", "type", msg.Type, "err", err)
		}
	}
}

// IsConnected reports whether a connection is tracked, the same test Send
// makes; with Reconnect off, a dropped connection still counts.
func (c *Client) IsConnected() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.conn != nil
}

// IsClosed returns true if the client has been closed.
func (c *Client) IsClosed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// trackedConn returns the currently tracked connection, or nil.
func (c *Client) trackedConn() net.Conn {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.conn
}

// StreamCall sends msgType with payload and streams the reply's chunks into
// w, returning the `.done` trailer message.
//
// ANY error return may leave partial bytes in `w`; only producer failures
// (the server sent a `.error` trailer) wrap ErrStreamFailed. Cancellation is
// best-effort: ctx is checked at chunk boundaries and in the wait loop, and
// the read loop itself is not interrupted. One stream may be in flight per
// client; a second call while one waits returns ErrStreamInFlight. The
// returned message is the `.done` payload.
//
// A misbehaving server emitting chunks after its trailer may deliver stray
// bytes to `w` after StreamCall has returned; likewise, a chunk handler
// already executing when StreamCall returns (cancellation, disconnect) may
// still write to `w` after it returns - do not reuse `w` concurrently. With
// `Reconnect` off, a mid-stream server death is detected only by ctx
// cancellation or `Client.Close` (the disconnect poll cannot see it, and
// neither can it see a reconnect that completes between the send and the
// capture); when cancellation and a disconnect coincide in the same poll
// window, either error may surface; a nil ctx panics (as a nil config does
// in `NewServer`/`NewClient`), while a nil `w` panics on the read goroutine
// when the first chunk arrives (the library does not guard a nil handler in
// `Handle` either); nor is a live server whose trailer failed to marshal
// detectable (see `server.StreamHandler`); and an immediate same-type
// `StreamCall` after a cancellation can consume the previous stream's
// residuals - a seq-mismatch abort, a trailer with no bytes, or the entire
// previous stream delivered as this call's reply - so separate same-type
// retries until the wire drains or use distinct types.
func (c *Client) StreamCall(ctx context.Context, msgType string, payload any, w io.Writer) (*goconduit.Message, error) {
	// Step 1: the same liveness check Send makes. A closed client surfaces
	// as ErrClientClosed via the wait loop's c.done arm below - Send itself
	// never returns ErrClientClosed.
	c.mu.RLock()
	conn := c.conn
	c.mu.RUnlock()
	if conn == nil {
		return nil, ErrNotConnected
	}

	// Step 2: one in-flight stream per client (contract 13).
	if !c.streamMu.TryLock() {
		return nil, ErrStreamInFlight
	}

	chunkType := msgType + goconduit.StreamChunkSuffix
	doneType := msgType + goconduit.StreamDoneSuffix
	errorType := msgType + goconduit.StreamErrorSuffix

	// Step 3: register the reserved-suffix handlers, saving any previous
	// values for the deferred restore.
	done := make(chan struct{})
	var closeOnce sync.Once
	finish := func() { closeOnce.Do(func() { close(done) }) }
	finished := func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}

	var (
		trailerMsg *goconduit.Message
		callErr    error
		expected   int
	)

	chunkHandler := func(_ *Client, msg *goconduit.Message) error {
		if finished() {
			return nil
		}
		var chunk goconduit.StreamChunk
		if err := msg.UnmarshalPayload(&chunk); err != nil {
			callErr = fmt.Errorf("goconduit: stream chunk protocol: %w", err)
			finish()
			return callErr
		}
		if chunk.Seq != expected {
			callErr = fmt.Errorf("goconduit: stream chunk protocol: seq %d, want %d", chunk.Seq, expected)
			finish()
			return callErr
		}
		expected++
		select {
		case <-ctx.Done():
			callErr = ctx.Err()
			finish()
			return nil
		default:
		}
		raw, err := base64.StdEncoding.DecodeString(chunk.Base64)
		if err != nil {
			callErr = fmt.Errorf("goconduit: stream chunk protocol: %w", err)
			finish()
			return callErr
		}
		if _, werr := w.Write(raw); werr != nil {
			callErr = werr
			finish()
			return nil
		}
		return nil
	}
	doneHandler := func(_ *Client, msg *goconduit.Message) error {
		if finished() {
			return nil
		}
		trailerMsg = msg
		finish()
		return nil
	}
	errorHandler := func(_ *Client, msg *goconduit.Message) error {
		if finished() {
			return nil
		}
		var streamErr goconduit.StreamError
		if err := msg.UnmarshalPayload(&streamErr); err != nil {
			callErr = fmt.Errorf("goconduit: stream error protocol: %w", err)
			finish()
			return callErr
		}
		callErr = fmt.Errorf("%w: %s", ErrStreamFailed, streamErr.Message)
		finish()
		return nil
	}

	c.mu.Lock()
	prevChunk, hadChunk := c.handlers[chunkType]
	c.handlers[chunkType] = chunkHandler
	prevDone, hadDone := c.handlers[doneType]
	c.handlers[doneType] = doneHandler
	prevError, hadError := c.handlers[errorType]
	c.handlers[errorType] = errorHandler
	c.mu.Unlock()
	// Step 7: the deferred restore always runs - it unregisters the three
	// handlers (contract 11), closes done exactly once via the shared Once
	// (a handler may have closed it already), and releases streamMu.
	defer func() {
		c.mu.Lock()
		if hadChunk {
			c.handlers[chunkType] = prevChunk
		} else {
			delete(c.handlers, chunkType)
		}
		if hadDone {
			c.handlers[doneType] = prevDone
		} else {
			delete(c.handlers, doneType)
		}
		if hadError {
			c.handlers[errorType] = prevError
		} else {
			delete(c.handlers, errorType)
		}
		c.mu.Unlock()
		closeOnce.Do(func() { close(done) })
		c.streamMu.Unlock()
	}()

	// Step 5: a cancelled ctx must not send the request at all.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.Send(msgType, payload); err != nil {
		return nil, err
	}
	entryConn := c.trackedConn()

	// Step 6: wait for the trailer, an error, cancellation, client close,
	// or the disconnection poll.
	ticker := time.NewTicker(250 * time.Millisecond) // disconnection poll (contract 14)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			if callErr != nil {
				return nil, callErr
			}
			return trailerMsg, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.done:
			return nil, ErrClientClosed
		case <-ticker.C:
			if tracked := c.trackedConn(); tracked != entryConn {
				return nil, ErrNotConnected
			}
		}
	}
}
