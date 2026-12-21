package harness

import (
	"encoding/json"
	"errors"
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

// SessionEvent is a snapshot of one committed row. Seq is its permanent log index.
type SessionEvent struct {
	Seq     int
	Type    string
	Payload map[string]any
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

// Append validates the entire payload before assigning a sequence number.
func (s *Session) Append(eventType string, payload map[string]any) (SessionEvent, error) {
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

	s.mu.Lock()
	event.Seq = len(s.log)
	s.log = append(s.log, event)
	if _, ok := surfaceRoles[eventType]; ok {
		s.surface = append(s.surface, event.Seq)
	}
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

// The first writer delivers all pending rows in order. Concurrent or reentrant
// appends can return while their notifications await the current callback.
func (s *Session) notifyFrom(seq int) {
	for {
		s.mu.Lock()
		if seq == len(s.log) {
			s.notifying = false
			s.mu.Unlock()
			return
		}
		event := s.log[seq]
		s.mu.Unlock()
		s.onEvent(s, event.clone())
		seq++
	}
}

// DeriveMessages projects the current surface into a fresh model request history.
func (s *Session) DeriveMessages() []Message {
	s.mu.RLock()
	defer s.mu.RUnlock()
	messages := make([]Message, len(s.surface))
	for i, seq := range s.surface {
		event := s.log[seq]
		content, _ := event.Payload["content"].(string)
		messages[i] = Message{Role: surfaceRoles[event.Type], Content: content}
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
