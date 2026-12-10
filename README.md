# GoConduit 🚀

> **Fork notice:** This is ConsulTent's independent fork of [binbandit/conduit](https://github.com/binbandit/conduit), and it doesn't track upstream. It's AI-driven: changes are developed with AI coding agents.

> "Because life's too short for complicated socket programming!" 

**Effortless, High-Performance Unix Socket Communication for Go**

Ever tried to get two processes to talk to each other and ended up feeling like you're herding cats? 🐱 We've been there! That's why we created GoConduit – your friendly neighborhood Unix socket library that makes inter-process communication as easy as sending a text message. 

## 🤔 The Problem

Picture this: You've got multiple Go services running on the same machine, all trying to have a nice chat with each other. But setting up TCP servers feels like organizing a dinner party where everyone speaks a different language. And HTTP? That's like sending a letter through the post office when your friend lives next door! 

## 💡 The Solution

Enter GoConduit! It's like having a magical pipe that connects your processes, but without the plumbing nightmares. Using Unix domain sockets (fancy term for "really fast local communication"), GoConduit lets your programs chat with each other at lightning speed. ⚡

## ✨ Why Developers Love GoConduit

- **🎯 Simple but Powerful:** Like a Swiss Army knife that you can actually figure out how to use
- **🔄 Bi-Directional Chat:** Programs can gossip back and forth, just like your favorite messaging app
- **🔒 Secure & Speedy:** Faster than TCP, safer than leaving your front door open
- **🛠️ Production-Ready:** Built like a tank, but drives like a Tesla
- **📝 Type-Safe:** Because nobody likes runtime surprises (except on their birthday)
- **😊 Developer Friendly:** Documentation that doesn't read like ancient hieroglyphics

## 🚀 Quick Start

### Installation
```bash
go get github.com/ConsulTent/goconduit   # Your journey begins here!
```

### The "Hello World" of Socket Communication

#### 🎭 Server Side (The Host of the Party)
```go
package main

import (
    "context"
    "fmt"
    "os"
    "os/signal"
    "github.com/ConsulTent/goconduit"
    "github.com/ConsulTent/goconduit/server"
)

func main() {
    // Create a context that will be canceled on interrupt
    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
    defer stop()

    cfg := goconduit.DefaultServerConfig("/tmp/app.sock")
    s := server.NewServer(cfg)

    // Define a handler for the "greeting" message type
    s.Handle("greeting", func(conn *server.Connection, msg *goconduit.Message) error {
        var greeting string
        if err := msg.UnmarshalPayload(&greeting); err != nil {
            return err
        }

        // Echo it back with some pizzazz
        return conn.Send("greeting", fmt.Sprintf("Server says hi back: %s", greeting))
    })

    // Start the server
    if err := s.Start(); err != nil {
        panic(err)
    }
    defer s.Stop()

    // Wait for interrupt signal
    <-ctx.Done()
}
```

#### 👋 Client Side (The Party Guest)
```go
package main

import (
    "fmt"
    "github.com/ConsulTent/goconduit"
    "github.com/ConsulTent/goconduit/client"
)

func main() {
    cfg := goconduit.DefaultClientConfig("/tmp/app.sock")
    c := client.NewClient(cfg)

    // Print responses from the server
    done := make(chan struct{})
    c.Handle("greeting", func(_ *client.Client, msg *goconduit.Message) error {
        var response string
        if err := msg.UnmarshalPayload(&response); err != nil {
            return err
        }
        fmt.Println("Received:", response)
        close(done)
        return nil
    })

    // Connect
    if err := c.Connect(); err != nil {
        panic(err)
    }
    defer c.Close()

    // Say hello
    if err := c.Send("greeting", "Hello, GoConduit!"); err != nil {
        panic(err)
    }

    // Wait for the reply
    <-done
}
```

## 🎨 Best Practices & Patterns

### 🎯 Message Types (Keep it Organized!)
```go
// Your message types, as organized as Marie Kondo's closet
const (
    MsgTypeHeartbeat = "heartbeat"  // The "you still there?" message
    MsgTypeCommand   = "command"    // The "please do this" message
    MsgTypeResponse  = "response"   // The "here's what happened" message
    MsgTypeEvent     = "event"      // The "guess what just happened!" message
)
```

### 🎭 Error Handling (Because Things Happen)
```go
// Client-side error handling (with style!)
if err := c.Send("command", cmd); err != nil {
    switch {
    case errors.Is(err, client.ErrNotConnected):
        // Connection went on vacation 🏖️
    default:
        // Something unexpected happened 🤷
    }
}
```

## 🚦 Production Tips

### 📊 Monitoring (Keep Your Eyes on the Prize)
- Set up health checks (like a regular doctor's appointment for your app)
- Use logging (because print statements are so 2010)
- Watch those connections (they're like teenagers - need constant monitoring)

### 🔐 Security (Better Safe Than Sorry)
- Lock down those socket files (no party crashers allowed!)
- Validate your messages (trust no one, not even yourself)
- Keep your secrets secret (obvious, but you'd be surprised...)

## 🤔 FAQ (The "I'm Glad You Asked" Section)

### 🏃‍♂️ Performance

**Q: Is it fast?**
A: Faster than your coffee break! We're talking 2-3x quicker than TCP/IP for local chats. Sub-millisecond latency that would make The Flash jealous.

**Q: Can it handle big messages?**
A: Up to 32MB by default - that's like 16,000 pages of text! Need more? Just adjust the `MaxMessageSize`. But remember, bigger isn't always better!

### 🏢 Enterprise Stuff

**Q: Can I trust it in production?**
A: As reliable as your favorite coffee machine! Used by companies processing millions of messages daily without breaking a sweat.

**Q: What about support?**
A: We've got your back! While it's open-source (free as in both beer AND speech 🍺), we're happy to discuss enterprise support if you need the VIP treatment.

## 🤝 Join the Fun!

- 📚 [Docs](https://godoc.org/github.com/ConsulTent/goconduit) (Actually readable!)
- 🐛 [Issues](https://github.com/ConsulTent/goconduit/issues) (Found a bug? Let's squash it!)

## 📜 License

MIT. See [LICENSE](LICENSE).

- Copyright (c) 2024 Brayden Moon: original author ([binbandit/conduit](https://github.com/binbandit/conduit))
- Copyright (c) 2026 ConsulTent Pte. Ltd.: fork changes

## 🤝 Contributing

Got ideas? We love ideas! Whether you're fixing typos or adding killer features, we're here for it. Join our merry band of socket enthusiasts and help make GoConduit even more awesome! 

---

Made with ❤️ by developers who got tired of complicated socket programming.

Remember: Life's too short for bad APIs! 🌟
