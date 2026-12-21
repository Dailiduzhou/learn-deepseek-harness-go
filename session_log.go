package harness

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
)

const (
	EventUserMessage      = "user/message"
	EventAssistantMessage = "assistant/message"
	EventAssistantChunk   = "assistant/chunk"
	EventToolResult       = "tool/result"
	SessionEventTopic     = "session/event"
)

var surfaceRoles = map[string]Role{
	EventUserMessage:      RoleUser,
	EventAssistantMessage: RoleAssistant,
	EventToolResult:       RoleTool,
}

var ErrInvalidSurfaceOp = errors.New("invalid surface op")

type SurfaceOpKind string

const (
	SurfaceOpAppend  SurfaceOpKind = "append"
	SurfaceOpReplace SurfaceOpKind = "replace"
)

// SurfaceOp records how an event changes the model's view of the log.
// Replace covers visible log sequence numbers in [Start, End).
type SurfaceOp struct {
	Op    SurfaceOpKind
	Start int
	End   int
}

func AppendSurfaceOp() *SurfaceOp {
	return &SurfaceOp{Op: SurfaceOpAppend}
}

func ReplaceSurfaceOp(start, end int) *SurfaceOp {
	return &SurfaceOp{Op: SurfaceOpReplace, Start: start, End: end}
}

func (op *SurfaceOp) clone() *SurfaceOp {
	if op == nil {
		return nil
	}
	cloned := *op
	return &cloned
}

// SessionEvent is a snapshot of one committed row. Seq is its permanent log index.
type SessionEvent struct {
	Seq       int
	Type      string
	Payload   map[string]any
	SurfaceOp *SurfaceOp // Nil for log-only events.
}

// Only objects and arrays can contain mutable data after JSON decoding.
func cloneJSONValue(value any) any {
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			out[key] = cloneJSONValue(item)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = cloneJSONValue(item)
		}
		return out
	default:
		return v
	}
}

func (e SessionEvent) clone() SessionEvent {
	e.Payload = cloneJSONValue(e.Payload).(map[string]any)
	e.SurfaceOp = e.SurfaceOp.clone()
	return e
}

// Session keeps an append-only log and the indices visible to the model.
type Session struct {
	id      string
	onEvent func(*Session, SessionEvent)

	mu        sync.RWMutex
	log       []SessionEvent
	surface   []int
	notifying bool
}

func NewSession(id string, onEvent func(*Session, SessionEvent)) *Session {
	return &Session{id: id, onEvent: onEvent}
}

func (s *Session) ID() string { return s.id }

func (s *Session) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.log)
}

func (s *Session) Log() []SessionEvent {
	s.mu.RLock()
	defer s.mu.RUnlock()
	log := make([]SessionEvent, len(s.log))
	for i, event := range s.log {
		log[i] = event.clone()
	}
	return log
}

func (s *Session) Event(seq int) (SessionEvent, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if seq < 0 || seq >= len(s.log) {
		return SessionEvent{}, false
	}
	return s.log[seq].clone(), true
}

func (s *Session) Surface() []int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.surface)
}

// Append adds a log row and makes message events visible on the surface.
func (s *Session) Append(eventType string, payload map[string]any) (SessionEvent, error) {
	return s.AppendWithOp(eventType, payload, nil)
}

// AppendWithOp commits a log row and its surface change atomically.
// A nil op selects the default behavior of Append.
func (s *Session) AppendWithOp(eventType string, payload map[string]any, op *SurfaceOp) (SessionEvent, error) {
	if payload == nil {
		payload = map[string]any{}
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return SessionEvent{}, err
	}
	event := SessionEvent{Type: eventType}
	if err := json.Unmarshal(data, &event.Payload); err != nil {
		return SessionEvent{}, err
	}

	event.SurfaceOp = op.clone()
	if _, ok := surfaceRoles[eventType]; ok && op == nil {
		event.SurfaceOp = AppendSurfaceOp()
	}

	s.mu.Lock()
	event.Seq = len(s.log)
	surface, err := s.surfaceAfter(eventType, event.Seq, event.SurfaceOp)
	if err != nil {
		s.mu.Unlock()
		return SessionEvent{}, err
	}
	s.log = append(s.log, event)
	s.surface = surface
	result := event.clone()
	notify := s.onEvent != nil && !s.notifying
	if notify {
		s.notifying = true
	}
	s.mu.Unlock()

	if notify {
		s.notifyFrom(event.Seq)
	}
	return result, nil
}

// surfaceAfter computes the next surface without changing session state.
// The caller holds s.mu.
func (s *Session) surfaceAfter(eventType string, seq int, op *SurfaceOp) ([]int, error) {
	if op == nil {
		return s.surface, nil
	}
	if _, ok := surfaceRoles[eventType]; !ok {
		return nil, fmt.Errorf("%w: %q derives no message; cannot join the surface", ErrInvalidSurfaceOp, eventType)
	}
	switch op.Op {
	case SurfaceOpAppend:
		return append(slices.Clone(s.surface), seq), nil
	case SurfaceOpReplace:
		// Earlier replacements can leave sequence numbers out of order.
		first, last := -1, -1
		for i, visible := range s.surface {
			if visible < op.Start || visible >= op.End {
				continue
			}
			if first == -1 {
				first = i
			} else if i != last+1 {
				return nil, fmt.Errorf("%w: [%d, %d) covers non-contiguous surface entries", ErrInvalidSurfaceOp, op.Start, op.End)
			}
			last = i
		}
		if first == -1 {
			return nil, fmt.Errorf("%w: [%d, %d) covers no surface entries", ErrInvalidSurfaceOp, op.Start, op.End)
		}
		return slices.Replace(slices.Clone(s.surface), first, last+1, seq), nil
	default:
		return nil, fmt.Errorf("%w: unknown op %q", ErrInvalidSurfaceOp, op.Op)
	}
}

// The first writer delivers all pending rows in order. Concurrent or reentrant
// appends can return while their notifications await the current callback.
func (s *Session) notifyFrom(seq int) {
	completed := false
	defer func() {
		if !completed {
			s.mu.Lock()
			s.notifying = false
			s.mu.Unlock()
		}
	}()
	for {
		s.mu.Lock()
		if seq == len(s.log) {
			s.notifying = false
			completed = true
			s.mu.Unlock()
			return
		}
		event := s.log[seq]
		s.mu.Unlock()
		s.onEvent(s, event.clone())
		seq++
	}
}

// DeriveMessages returns the text projection used by text-only models.
func (s *Session) DeriveMessages() []Message {
	return textMessages(s.DeriveToolMessages())
}

func textMessages(history []ToolMessage) []Message {
	messages := make([]Message, len(history))
	for i, entry := range history {
		messages[i] = entry.Message
	}
	return messages
}

// DeriveToolMessages restores the complete surface, including call/result links.
func (s *Session) DeriveToolMessages() []ToolMessage {
	s.mu.RLock()
	defer s.mu.RUnlock()
	messages := make([]ToolMessage, len(s.surface))
	for i, seq := range s.surface {
		event := s.log[seq]
		content, _ := event.Payload["content"].(string)
		messages[i].Message = Message{Role: surfaceRoles[event.Type], Content: content}
		switch event.Type {
		case EventAssistantMessage:
			calls, _ := event.Payload["tool_calls"].([]any)
			for _, raw := range calls {
				entry, ok := raw.(map[string]any)
				if !ok {
					continue
				}
				id, _ := entry["id"].(string)
				name, _ := entry["name"].(string)
				args, _ := cloneJSONValue(entry["args"]).(map[string]any)
				messages[i].ToolCalls = append(messages[i].ToolCalls, ToolCall{ID: id, Name: name, Args: args})
			}
		case EventToolResult:
			messages[i].CallID, _ = event.Payload["call_id"].(string)
		}
	}
	return messages
}

var (
	ErrSessionExists = errors.New("session already exists")
	SessionsKey      = NewServiceKey[*SessionStore]("sessions")
)

// SessionStore publishes committed events from its sessions on a shared context.
type SessionStore struct {
	ctx      *Context
	mu       sync.RWMutex
	sessions map[string]*Session
}

func NewSessionStore(ctx *Context) *SessionStore {
	return &SessionStore{ctx: ctx, sessions: make(map[string]*Session)}
}

func (store *SessionStore) Create(id string) (*Session, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if _, exists := store.sessions[id]; exists {
		return nil, ErrSessionExists
	}
	session := NewSession(id, func(s *Session, event SessionEvent) {
		store.ctx.Emit(SessionEventTopic, s, event)
	})
	store.sessions[id] = session
	return session, nil
}

func (store *SessionStore) Get(id string) (*Session, bool) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	session, ok := store.sessions[id]
	return session, ok
}

func SessionLogPlugin(ctx *Context) error {
	_, err := Provide(ctx, SessionsKey, NewSessionStore(ctx))
	return err
}
