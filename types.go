// Package goconduit defines the message type and the configuration that the
// client and server packages share for communication over Unix domain sockets.
//
// A message is one JSON object with a "type" name and a raw JSON payload,
// decoded with UnmarshalPayload. A config is copied when a server or client is
// constructed, so changing it afterwards has no effect.
//
// The stream primitive (StreamChunk, DefaultStreamChunkSize) defines the wire
// shapes shared by server.HandleStream and client.StreamCall for
// request-stream-reply exchanges.
package goconduit

import (
	"encoding/json"
	"fmt"
)

// Message represents a structured message that can be sent over the Unix socket.
type Message struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

// NewMessage creates a new Message with the given type and payload. It
// returns an error when the payload cannot be marshaled.
func NewMessage(msgType string, payload interface{}) (*Message, error) {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal payload: %w", err)
	}

	return &Message{
		Type:    msgType,
		Payload: payloadBytes,
	}, nil
}

// UnmarshalPayload unmarshals the message payload into the provided interface.
func (m *Message) UnmarshalPayload(v interface{}) error {
	return json.Unmarshal(m.Payload, v)
}
