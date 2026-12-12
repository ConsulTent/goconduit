package goconduit

import (
	"log/slog"
	"time"
)

// ServerConfig holds configuration options for the server.
//
// The configuration must not be modified after being passed to NewServer/NewClient; changes have no effect.
//
// Fields:
//   - SocketPath: Filesystem path to the Unix domain socket.
//   - SocketPermissions: Filesystem permissions for the socket file.
//     POSIX-only; ignored on Windows, where protection comes from directory ACLs.
//   - Logger: A *slog.Logger for outputting server logs; nil resolves to slog.Default() at construction.
//   - ReadTimeout: Maximum duration for reading a single message from a client.
//   - WriteTimeout: Maximum duration for writing a single message to a client.
//   - MaxMessageSize: Read budget per message, in bytes, not a strict size
//     limit. The budget resets before each message; a message still incomplete
//     after the budget is spent ends the connection. The JSON decoder reads
//     ahead, and those bytes are charged to the message being decoded, so a
//     message pipelined behind another one can exceed the budget by up to
//     MaxMessageSize.
//   - StreamChunkSize: Number of raw bytes one chunk message carries,
//     before base64 encoding. Values <= 0 mean DefaultStreamChunkSize. The
//     effective size is clamped to fit within MaxMessageSize for any budget
//     that can carry a 256-byte chunk.
type ServerConfig struct {
	SocketPath        string
	SocketPermissions uint32
	Logger            *slog.Logger
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	MaxMessageSize    int64
	StreamChunkSize   int
}

// DefaultServerConfig returns a ServerConfig with standard default values.
//
// Example usage:
//
//	socketPath := filepath.Join(os.TempDir(), "app.sock")
//	cfg := goconduit.DefaultServerConfig(socketPath)
//	s := server.NewServer(cfg)
func DefaultServerConfig(socketPath string) *ServerConfig {
	return &ServerConfig{
		SocketPath:        socketPath,
		SocketPermissions: 0666,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		MaxMessageSize:    32 * 1024 * 1024, // 32MB default
		StreamChunkSize:   DefaultStreamChunkSize,
	}
}

// ClientConfig holds configuration options for the client.
//
// The configuration must not be modified after being passed to NewServer/NewClient; changes have no effect.
//
// Fields:
//   - SocketPath: Filesystem path to the Unix domain socket the client connects to.
//   - Logger: A *slog.Logger for outputting client logs; nil resolves to slog.Default() at construction.
//   - ReadTimeout: Maximum duration for reading a single message from the server.
//   - WriteTimeout: Maximum duration for writing a single message to the server.
//   - MaxMessageSize: Read budget per message, in bytes, not a strict size
//     limit. The budget resets before each message; a message still incomplete
//     after the budget is spent ends the connection. The JSON decoder reads
//     ahead, and those bytes are charged to the message being decoded, so a
//     message pipelined behind another one can exceed the budget by up to
//     MaxMessageSize.
//   - Reconnect: If true, the client will attempt to reconnect on connection loss.
//   - ReconnectDelay: Delay between reconnection attempts if Reconnect is true.
type ClientConfig struct {
	SocketPath     string
	Logger         *slog.Logger
	ReadTimeout    time.Duration
	WriteTimeout   time.Duration
	MaxMessageSize int64
	Reconnect      bool
	ReconnectDelay time.Duration
}

// DefaultClientConfig returns a ClientConfig with standard default values.
//
// Example usage:
//
//	socketPath := filepath.Join(os.TempDir(), "app.sock")
//	cfg := goconduit.DefaultClientConfig(socketPath)
//	c := client.NewClient(cfg)
//	if err := c.Connect(); err != nil { ... }
func DefaultClientConfig(socketPath string) *ClientConfig {
	return &ClientConfig{
		SocketPath:     socketPath,
		ReadTimeout:    30 * time.Second,
		WriteTimeout:   30 * time.Second,
		MaxMessageSize: 32 * 1024 * 1024, // 32MB default
		Reconnect:      true,
		ReconnectDelay: 5 * time.Second,
	}
}
