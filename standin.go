package harness

import (
	"context"
	"errors"
	"iter"
	"slices"
	"sync"
)

// ErrNoScriptedResponse indicates that the response queue is empty.
var ErrNoScriptedResponse = errors.New("no scripted response remaining")

// ScriptedResponse is one assistant reply, including any requested calls.
type ScriptedResponse struct {
	Text      string
	ToolCalls []ToolCall
}

// ScriptedModel serves canned responses in order and is safe for concurrent use.
type ScriptedModel struct {
	mu        sync.Mutex
	responses []string
	calls     [][]ToolCall
}

// NewScriptedModel copies the supplied responses into a private queue.
func NewScriptedModel(responses ...string) *ScriptedModel {
	return &ScriptedModel{responses: slices.Clone(responses)}
}

func NewScriptedModelWithResponses(responses ...ScriptedResponse) *ScriptedModel {
	sm := &ScriptedModel{responses: make([]string, len(responses)), calls: make([][]ToolCall, len(responses))}
	for i, response := range responses {
		sm.responses[i] = response.Text
		sm.calls[i] = cloneToolCalls(response.ToolCalls)
	}
	return sm
}

func cloneToolCalls(calls []ToolCall) []ToolCall {
	out := slices.Clone(calls)
	for i, call := range out {
		if call.Args != nil {
			out[i].Args = cloneJSONValue(call.Args).(map[string]any)
		}
	}
	return out
}

func (sm *ScriptedModel) pop() (ScriptedResponse, bool) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if len(sm.responses) == 0 {
		return ScriptedResponse{}, false
	}
	response := ScriptedResponse{Text: sm.responses[0]}
	sm.responses[0] = ""
	sm.responses = sm.responses[1:]
	if len(sm.calls) != 0 {
		response.ToolCalls = sm.calls[0]
		sm.calls[0] = nil
		sm.calls = sm.calls[1:]
	}
	return response, true
}

// Stream consumes one response when iteration starts, ignoring the request.
func (sm *ScriptedModel) Stream(ctx context.Context, _ ModelRequest) iter.Seq2[StreamEvent, error] {
	return func(yield func(StreamEvent, error) bool) {
		emit := func(event StreamEvent, streamErr error) bool {
			if err := ctx.Err(); err != nil {
				yield(StreamEvent{}, err)
				return false
			}
			return yield(event, streamErr)
		}
		if err := ctx.Err(); err != nil {
			yield(StreamEvent{}, err)
			return
		}
		response, ok := sm.pop()
		if !ok {
			emit(StreamEvent{}, ErrNoScriptedResponse)
			return
		}
		for _, piece := range chunkText(response.Text, 3) {
			if !emit(StreamEvent{Kind: StreamEventChunk, Chunk: piece}, nil) {
				return
			}
		}
		final := Message{Role: RoleAssistant, Content: response.Text}
		event := StreamEvent{Kind: StreamEventMessage, Message: &final}
		if len(response.ToolCalls) > 0 {
			event.ToolCalls = &response.ToolCalls
		}
		emit(event, nil)
	}
}

// chunkText splits text into at most n pieces of equal rune count except the last.
func chunkText(text string, n int) []string {
	runes := []rune(text)
	size := max(1, (len(runes)+n-1)/n)
	var chunks []string
	for piece := range slices.Chunk(runes, size) {
		chunks = append(chunks, string(piece))
	}
	return chunks
}

// DrainStream collects chunks up to the final message or the first error.
func DrainStream(seq iter.Seq2[StreamEvent, error]) (chunks []string, final Message, err error) {
	for event, err := range seq {
		if err != nil {
			return chunks, Message{}, err
		}
		switch event.Kind {
		case StreamEventChunk:
			chunks = append(chunks, event.Chunk)
		case StreamEventMessage:
			if event.Message == nil {
				return chunks, Message{}, errors.New("missing message in final event")
			}
			return chunks, *event.Message, nil
		}
	}
	return chunks, Message{}, errors.New("stream ended without a final message")
}
