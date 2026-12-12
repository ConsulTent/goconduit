package client_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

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

func ExampleClient_StreamCall() {
	socketPath, cleanup := newTempSocket()
	defer cleanup()
	srvCfg := goconduit.DefaultServerConfig(socketPath)
	srvCfg.StreamChunkSize = 3 // tiny chunks so the demo streams in pieces
	srv := server.NewServer(srvCfg)
	srv.HandleStream("download", func(_ *server.Connection, _ *goconduit.Message) (io.Reader, any, error) {
		return strings.NewReader("hello stream world"), nil, nil
	})
	if err := srv.Start(); err != nil {
		panic(err)
	}
	defer srv.Stop()
	c := client.NewClient(goconduit.DefaultClientConfig(socketPath))
	if err := c.Connect(); err != nil {
		panic(err)
	}
	defer c.Close()
	var buf bytes.Buffer
	if _, err := c.StreamCall(context.Background(), "download", nil, &buf); err != nil {
		panic(err)
	}
	fmt.Println(buf.String(), len(buf.String()), "bytes")
	// Output: hello stream world 18 bytes
}
