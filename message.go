package harness

import (
	"context"
	"iter"
)

// Role identifies the sender of a message.
type Role string

const (
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	RoleTool      Role = "tool"
)

// Message is a conversation entry passed by value.
type Message struct {
	Role    Role
	Content string
}

// ModelRequest holds the conversation supplied to a model.
type ModelRequest struct {
	Messages []Message
}

// StreamEventKind identifies the payload of a stream event.
type StreamEventKind string

const (
	StreamEventChunk   StreamEventKind = "chunk"
	StreamEventMessage StreamEventKind = "message"
)

// StreamEvent carries either a text chunk or the complete message.
type StreamEvent struct {
	Kind    StreamEventKind
	Chunk   string   // Set for StreamEventChunk.
	Message *Message // Set for StreamEventMessage.
}

// Model streams text chunks followed by a final message, or stops on error.
type Model func(ctx context.Context, req ModelRequest) iter.Seq2[StreamEvent, error]
