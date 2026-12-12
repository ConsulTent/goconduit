package server_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/ConsulTent/goconduit"
	"github.com/ConsulTent/goconduit/client"
	"github.com/ConsulTent/goconduit/server"
)

// newTempSocket returns a socket path in a fresh short-lived directory and a
// function that removes that directory. The path stays short because a Unix
// socket path is limited to 107 bytes on Windows and Linux.
func newTempSocket() (socketPath string, cleanup func()) {
	dir, err := os.MkdirTemp("", "gocd")
	if err != nil {
		panic(err)
	}
	return filepath.Join(dir, "s.sock"), func() { os.RemoveAll(dir) }
}

func Example() {
	socketPath, cleanup := newTempSocket()
	defer cleanup()
	srv := server.NewServer(goconduit.DefaultServerConfig(socketPath))
	srv.Handle("ping", func(conn *server.Connection, _ *goconduit.Message) error {
		return conn.Send("pong", nil)
	})
	if err := srv.Start(); err != nil {
		panic(err)
	}
	defer srv.Stop()
	c := client.NewClient(goconduit.DefaultClientConfig(socketPath))
	reply := make(chan string, 1)
	c.Handle("pong", func(_ *client.Client, msg *goconduit.Message) error {
		reply <- msg.Type
		return nil
	})
	if err := c.Connect(); err != nil {
		panic(err)
	}
	defer c.Close()
	if err := c.Send("ping", nil); err != nil {
		panic(err)
	}
	fmt.Println("received", <-reply)
	// Output: received pong
}

func ExampleServer_Start() {
	socketPath, cleanup := newTempSocket()
	defer cleanup()
	first := server.NewServer(goconduit.DefaultServerConfig(socketPath))
	if err := first.Start(); err != nil {
		panic(err)
	}
	defer first.Stop()
	// A second server on the same path is refused: the first one is live.
	second := server.NewServer(goconduit.DefaultServerConfig(socketPath))
	err := second.Start()
	fmt.Println(errors.Is(err, server.ErrSocketInUse))
	// Output: true
}
