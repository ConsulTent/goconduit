package goconduit_test

import (
	"fmt"

	"github.com/ConsulTent/goconduit"
)

func ExampleNewMessage() {
	msg, err := goconduit.NewMessage("greeting", "hello")
	if err != nil {
		panic(err)
	}
	fmt.Printf("%s %s\n", msg.Type, msg.Payload)
	// Output: greeting "hello"
}

func ExampleMessage_UnmarshalPayload() {
	msg, err := goconduit.NewMessage("user", map[string]int{"id": 7})
	if err != nil {
		panic(err)
	}
	var user struct {
		ID int `json:"id"`
	}
	if err := msg.UnmarshalPayload(&user); err != nil {
		panic(err)
	}
	fmt.Println("user id:", user.ID)
	// Output: user id: 7
}
