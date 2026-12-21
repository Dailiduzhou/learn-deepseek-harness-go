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

// ToolCall requests one invocation and identifies its matching result.
type ToolCall struct {
	ID   string         `json:"id"`
	Name string         `json:"name"`
	Args map[string]any `json:"args"`
}

// ToolSchema describes the tool to the model. Every parameter is required.
type ToolSchema struct {
	Name        string            `json:"name"`
	Description string            `json:"description"`
	Params      map[string]string `json:"params"`
}

// Message is a conversation entry passed by value.
type Message struct {
	Role    Role
	Content string
}

// ToolMessage preserves call metadata alongside the comparable text message.
type ToolMessage struct {
	Message
	ToolCalls []ToolCall
	CallID    string
}

// ModelRequest holds the conversation supplied to a model.
type ModelRequest struct {
	System   string
	Messages []Message
	History  []ToolMessage // Same surface, with tool calls and result IDs.
	Tools    []ToolSchema
}

// StreamEventKind identifies the payload of a stream event.
type StreamEventKind string

const (
	StreamEventChunk   StreamEventKind = "chunk"
	StreamEventMessage StreamEventKind = "message"
)

// StreamEvent carries either a text chunk or the complete message.
type StreamEvent struct {
	Kind      StreamEventKind
	Chunk     string      // Set for StreamEventChunk.
	Message   *Message    // Set for StreamEventMessage.
	ToolCalls *[]ToolCall // Optional calls on the final event. A pointer keeps events comparable.
}

// Model streams text chunks followed by a final message, or stops on error.
type Model func(ctx context.Context, req ModelRequest) iter.Seq2[StreamEvent, error]
