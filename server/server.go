// Package server listens on a Unix socket path, accepts multiple clients built
// with the client package, and dispatches typed JSON messages to handlers by
// type.
//
// Start never takes over a path that a live server is serving: it fails with
// an error wrapping ErrSocketInUse instead.
package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ConsulTent/goconduit"
)

// ErrSocketInUse is returned by Start when the configured socket path is
// served by a live server, or when a failed bind cannot be proven to be a
// leftover from a crashed previous run. Callers can test for it with
// errors.Is to distinguish a refused start from other bind failures.
var ErrSocketInUse = errors.New("socket path is served by a live server")

// ErrServerStopped is returned by Start when the server has already been
// stopped. Callers can test for it with errors.Is to distinguish a refused
// start from other failures.
var ErrServerStopped = errors.New("server already stopped")

// connSeq makes connection IDs unique within the process: a time-based ID
// can repeat for connections accepted within the same clock tick.
var connSeq atomic.Uint64

// wsaECONNREFUSED is the typed errno the Windows network stack actually
// returns for a refused connect. syscall.ECONNREFUSED compiles on windows
// but is an invented APPLICATION_ERROR constant that never matches a real
// error. Errno 10061 lies beyond every POSIX errno range, so matching it is
// inert on linux/darwin, where syscall.ECONNREFUSED does the real matching.
const wsaECONNREFUSED = syscall.Errno(10061)

// Handler is a function type that processes incoming messages of a specific type.
// The 'conn' parameter provides context about the client connection and methods to send responses.
// The 'msg' parameter is the incoming message.
//
// Handlers should return nil on success or an error if processing fails.
//
// Handlers run synchronously on the connection's read goroutine, so a handler
// that blocks delays every later message on that connection. A handler's error
// is logged and the connection stays open.
type Handler func(*Connection, *goconduit.Message) error

// Server represents a Unix domain socket server that can accept multiple client connections
// and exchange JSON-encoded messages with them.
//
// It supports registering handlers for specific message types and broadcasting messages
// to all connected clients.
type Server struct {
	config    *goconduit.ServerConfig
	logger    *slog.Logger
	listener  net.Listener
	handlers  map[string]Handler
	mu        sync.RWMutex
	conns     map[*Connection]struct{}
	done      chan struct{}
	closeOnce sync.Once
}

// Connection represents a single client connection to the server.
//
// Each Connection:
//   - Has a unique ID
//   - Allows message sends back to the client
type Connection struct {
	conn   net.Conn
	server *Server
	done   chan struct{}
	id     string
	mu     sync.Mutex
	// serializes writes on conn; Close does not take it — a close mid-Encode surfaces as a write error
	writeMu sync.Mutex
}

// NewServer creates a new Server using the provided configuration.
// Panics if config is nil.
//
// Example:
//
//	socketPath := filepath.Join(os.TempDir(), "app.sock")
//	cfg := goconduit.DefaultServerConfig(socketPath)
//	s := server.NewServer(cfg)
//	if err := s.Start(); err != nil { ... }
func NewServer(config *goconduit.ServerConfig) *Server {
	if config == nil {
		panic("config cannot be nil")
	}
	logger := config.Logger
	if config.Logger == nil {
		logger = slog.Default()
	}
	// Freeze the config: later mutations of the caller's struct must not
	// affect this server (the read loops read it per message).
	cfg := *config
	return &Server{
		config:   &cfg,
		logger:   logger,
		handlers: make(map[string]Handler),
		conns:    make(map[*Connection]struct{}),
		done:     make(chan struct{}),
	}
}

// Handle registers a handler function for a given message type.
// If a message with the specified type is received, the handler is invoked.
func (s *Server) Handle(msgType string, handler Handler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handlers[msgType] = handler
}

// Start binds the configured Unix domain socket and returns once the socket is
// bound; connections are accepted in the background. To stop, call Stop.
//
// Calling Start on a server that is already running returns an error wrapping
// ErrSocketInUse.
//
// Start never hijacks a socket path served by a live server: when the bind fails, it probes
// the path and returns an error wrapping ErrSocketInUse unless the failure is provably a
// leftover from a crashed previous run (probe refused, or the path is missing or a plain
// regular file), in which case the stale path is removed and the bind retried once.
// A directory is never removed.
//
// Start refuses with an error wrapping ErrServerStopped if the server has already been
// stopped; it never silently re-listens after Stop.
func (s *Server) Start() error {
	// Cheap early-out: a stopped server must not touch the filesystem at all.
	select {
	case <-s.done:
		return fmt.Errorf("%w: called after Stop", ErrServerStopped)
	default:
	}

	listener, err := net.Listen("unix", s.config.SocketPath)
	if err != nil {
		// The bind failed. Probe the path before touching it: a live server
		// must never be silently deleted or taken over.
		probeConn, probeErr := net.DialTimeout("unix", s.config.SocketPath, 250*time.Millisecond)
		if probeErr == nil {
			probeConn.Close()
			return fmt.Errorf("%w: %s", ErrSocketInUse, s.config.SocketPath)
		}

		// Classify. Stale only if provably nobody serves the path: a refused
		// probe, or the path is missing, or it is a plain regular file. A
		// directory is never stale, and anything unprovable (permission
		// denied, timeout, ...) stays conservative and carries the probe
		// cause.
		fi, statErr := os.Stat(s.config.SocketPath)
		refused := errors.Is(probeErr, syscall.ECONNREFUSED) || errors.Is(probeErr, wsaECONNREFUSED)
		stale := refused || (statErr == nil && fi.Mode().IsRegular()) || os.IsNotExist(statErr)
		if statErr == nil && fi.IsDir() {
			stale = false
		}

		if !stale {
			return fmt.Errorf("%w: %s (probe: %v)", ErrSocketInUse, s.config.SocketPath, probeErr)
		}

		if err := os.RemoveAll(s.config.SocketPath); err != nil {
			return fmt.Errorf("failed to remove stale socket: %w", err)
		}

		listener, err = net.Listen("unix", s.config.SocketPath)
		if err != nil {
			return fmt.Errorf("failed to start server: %w", err)
		}
	}

	// Apply permissions to the socket file (POSIX-only; skipped on Windows,
	// where protection comes from directory ACLs).
	if runtime.GOOS != "windows" {
		if err := os.Chmod(s.config.SocketPath, os.FileMode(s.config.SocketPermissions)); err != nil {
			listener.Close()
			return fmt.Errorf("failed to set socket permissions: %w", err)
		}
	}

	// Critical section: Stop may fire while we were binding. Either we assign
	// before Stop's read under the same mutex (Stop closes this listener), or
	// we observe done closed here and close our own listener; the assignment
	// after Stop's read is the leak window this check closes. The close error
	// is only logged — the refusal error must win so errors.Is keeps matching
	// ErrServerStopped. Close also unlinks the just-bound socket file, so no
	// extra cleanup is needed.
	s.mu.Lock()
	select {
	case <-s.done:
		s.mu.Unlock()
		if closeErr := listener.Close(); closeErr != nil {
			s.logger.Error("failed to close listener after stop", "err", closeErr)
		}
		return fmt.Errorf("%w: called after Stop", ErrServerStopped)
	default:
		s.listener = listener
	}
	s.mu.Unlock()

	s.logger.Info("server started", "path", s.config.SocketPath)

	go s.acceptConnections()
	return nil
}

// Stop closes the listener and every open connection, and removes the socket
// file only if the server was started. It is safe to call more than once;
// subsequent calls have no effect.
func (s *Server) Stop() error {
	var err error
	s.closeOnce.Do(func() {
		close(s.done)

		s.mu.Lock()
		if s.listener != nil {
			err = s.listener.Close()

			// Only the server that actually bound the path may remove the
			// socket file; a refused Start (nil listener) must not delete a
			// live server's socket.
			if err2 := os.RemoveAll(s.config.SocketPath); err2 != nil && err == nil {
				err = err2
			}
		}

		for conn := range s.conns {
			conn.Close()
		}
		s.mu.Unlock()
	})
	return err
}

func (s *Server) acceptConnections() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.done:
				return
			default:
				s.logger.Error("failed to accept connection", "err", err)
				continue
			}
		}

		clientConn := &Connection{
			conn:   conn,
			server: s,
			done:   make(chan struct{}),
			id:     generateConnID(),
		}

		s.mu.Lock()
		s.conns[clientConn] = struct{}{}
		s.mu.Unlock()

		s.logger.Info("new connection established", "conn", clientConn.id)
		go s.handleConnection(clientConn)
	}
}

func (s *Server) handleConnection(conn *Connection) {
	defer func() {
		conn.Close()
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		s.logger.Info("connection closed", "conn", conn.id)
	}()

	limited := &io.LimitedReader{R: conn.conn, N: s.config.MaxMessageSize}
	decoder := json.NewDecoder(limited)

	for {
		select {
		case <-s.done:
			return
		case <-conn.done:
			return
		default:
			// Per-message limits:
			//  1. Reset the MaxMessageSize budget.
			//  2. Block in More, with no deadline, until a message starts (idle conns stay open).
			//  3. Give the rest of the message ReadTimeout.
			// If More fails, Decode returns the same error.
			limited.N = s.config.MaxMessageSize
			conn.conn.SetReadDeadline(time.Time{})
			decoder.More()
			if s.config.ReadTimeout > 0 {
				conn.conn.SetReadDeadline(time.Now().Add(s.config.ReadTimeout))
			}

			var msg goconduit.Message
			if err := decoder.Decode(&msg); err != nil {
				// Mirror the client's IsClosed guard: a decode error racing
				// Stop (whose conn closes surface as decode errors) is
				// expected shutdown noise, not a failure worth logging.
				stopping := false
				select {
				case <-s.done:
					stopping = true
				default:
				}
				if err != io.EOF && !stopping {
					s.logger.Error("failed to decode message", "conn", conn.id, "err", err)
				}
				return
			}

			s.mu.RLock()
			handler, exists := s.handlers[msg.Type]
			s.mu.RUnlock()

			if !exists {
				s.logger.Warn("no handler for message type", "type", msg.Type, "conn", conn.id)
				continue
			}

			if err := handler(conn, &msg); err != nil {
				s.logger.Error("handler error", "type", msg.Type, "conn", conn.id, "err", err)
			}
		}
	}
}

// Send sends a message of the given type and payload back to the client of this connection.
// Returns an error if the message could not be encoded or sent.
func (c *Connection) Send(msgType string, payload interface{}) error {
	msg, err := goconduit.NewMessage(msgType, payload)
	if err != nil {
		return err
	}

	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if c.server.config.WriteTimeout > 0 {
		c.conn.SetWriteDeadline(time.Now().Add(c.server.config.WriteTimeout))
	}

	return json.NewEncoder(c.conn).Encode(msg)
}

// Close terminates the client connection. Safe to call multiple times.
func (c *Connection) Close() error {
	var err error
	c.mu.Lock()
	select {
	case <-c.done:
		// already closed
	default:
		close(c.done)
		err = c.conn.Close()
	}
	c.mu.Unlock()
	return err
}

// Broadcast sends a message of the given type and payload to all connected clients.
// Send failures on individual connections are logged; Broadcast returns an
// error only when the payload cannot be marshaled.
func (s *Server) Broadcast(msgType string, payload interface{}) error {
	msg, err := goconduit.NewMessage(msgType, payload)
	if err != nil {
		return err
	}

	// Snapshot the connection set, then send outside the lock: each Send
	// performs network I/O and must not run under s.mu.
	s.mu.RLock()
	conns := make([]*Connection, 0, len(s.conns))
	for conn := range s.conns {
		conns = append(conns, conn)
	}
	s.mu.RUnlock()

	for _, conn := range conns {
		if err := conn.Send(msg.Type, msg.Payload); err != nil {
			s.logger.Error("failed to broadcast", "conn", conn.id, "err", err)
		}
	}

	return nil
}

// ID returns the unique identifier of this connection.
func (c *Connection) ID() string {
	return c.id
}

func generateConnID() string {
	return fmt.Sprintf("conn_%d_%d", os.Getpid(), connSeq.Add(1))
}
