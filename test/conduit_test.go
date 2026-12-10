package test

import (
	"encoding/json"
	"testing"

	"github.com/ConsulTent/goconduit"
)

func TestNewMessage(t *testing.T) {
	payload := map[string]interface{}{
		"hello": "world",
	}
	msg, err := goconduit.NewMessage("greeting", payload)
	if err != nil {
		t.Fatalf("Expected no error, got %v", err)
	}

	if msg.Type != "greeting" {
		t.Errorf("Expected message type 'greeting', got '%s'", msg.Type)
	}

	var decoded map[string]interface{}
	if err := json.Unmarshal(msg.Payload, &decoded); err != nil {
		t.Fatalf("Failed to unmarshal payload: %v", err)
	}

	if decoded["hello"] != "world" {
		t.Errorf("Expected payload[hello] = 'world', got '%v'", decoded["hello"])
	}
}

func TestUnmarshalPayload(t *testing.T) {
	msg, err := goconduit.NewMessage("test", map[string]string{"key": "value"})
	if err != nil {
		t.Fatalf("Failed to create message: %v", err)
	}

	var data map[string]string
	if err := msg.UnmarshalPayload(&data); err != nil {
		t.Fatalf("Failed to unmarshal payload: %v", err)
	}

	if data["key"] != "value" {
		t.Errorf("Expected data[key] = 'value', got '%s'", data["key"])
	}
}
