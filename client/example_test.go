package client_test

import (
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
	srv.Handle("echo", func(conn *server.Connection, msg *goconduit.Message) error {
		var text string
		if err := msg.UnmarshalPayload(&text); err != nil {
			return err
		}
		return conn.Send("echo", text)
	})
	if err := srv.Start(); err != nil {
		panic(err)
	}
	defer srv.Stop()
	c := client.NewClient(goconduit.DefaultClientConfig(socketPath))
	reply := make(chan string, 1)
	c.Handle("echo", func(_ *client.Client, msg *goconduit.Message) error {
		var text string
		if err := msg.UnmarshalPayload(&text); err != nil {
			return err
		}
		reply <- text
		return nil
	})
	if err := c.Connect(); err != nil {
		panic(err)
	}
	defer c.Close()
	if err := c.Send("echo", "hello"); err != nil {
		panic(err)
	}
	fmt.Println(<-reply)
	// Output: hello
}
