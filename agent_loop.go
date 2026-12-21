package harness

import (
	"context"
	"errors"
	"sync"
)

// Turn and step boundaries describe the log without changing the surface.
const (
	EventTurnStart     = "turn/start"
	EventTurnEnd       = "turn/end"
	EventStepStart     = "step/start"
	EventStepEnd       = "step/end"
	EventRequestHeader = "request/header"
)

type AgentStatus string

const (
	AgentStatusIdle    AgentStatus = "idle"
	AgentStatusRunning AgentStatus = "running"
)

var (
	ErrAgentBusy   = errors.New("agent is mid-turn")
	ErrAgentExists = errors.New("agent already exists")
	AgentsKey      = NewServiceKey[*AgentRegistry]("agents")
)

// Agent drives one turn at a time. All conversation history lives in the session.
type Agent struct {
	session *Session

	mu     sync.Mutex
	model  Model
	status AgentStatus
}

func NewAgent(session *Session, model Model) *Agent {
	return &Agent{session: session, model: model, status: AgentStatusIdle}
}

func (a *Agent) Session() *Session { return a.session }

func (a *Agent) Status() AgentStatus {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.status
}

// SetModel changes the model for subsequent calls without interrupting a stream.
func (a *Agent) SetModel(model Model) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.model = model
}

// Send claims the turn before writing anything. Listeners and the model may
// call back into the agent, so neither runs under the agent lock.
func (a *Agent) Send(ctx context.Context, text string) error {
	a.mu.Lock()
	if a.status == AgentStatusRunning {
		a.mu.Unlock()
		return ErrAgentBusy
	}
	a.status = AgentStatusRunning
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		a.status = AgentStatusIdle
		a.mu.Unlock()
	}()

	if _, err := a.session.Append(EventUserMessage, map[string]any{"content": text}); err != nil {
		return err
	}
	if _, err := a.session.Append(EventTurnStart, nil); err != nil {
		return err
	}
	for {
		reason, err := a.step(ctx)
		if err != nil {
			return err
		}
		if reason != "" {
			break
		}
	}
	_, err := a.session.Append(EventTurnEnd, nil)
	return err
}

func (a *Agent) step(ctx context.Context) (string, error) {
	if _, err := a.session.Append(EventStepStart, nil); err != nil {
		return "", err
	}
	messages := a.session.DeriveMessages()
	if _, err := a.session.Append(EventRequestHeader, map[string]any{"messages": len(messages)}); err != nil {
		return "", err
	}

	a.mu.Lock()
	model := a.model
	a.mu.Unlock()
	receivedMessage := false
	for event, err := range model(ctx, ModelRequest{Messages: messages}) {
		if err != nil {
			return "", err
		}
		switch event.Kind {
		case StreamEventChunk:
			_, err = a.session.Append(EventAssistantChunk, map[string]any{"text": event.Chunk})
		case StreamEventMessage:
			if event.Message != nil {
				_, err = a.session.Append(EventAssistantMessage, map[string]any{"content": event.Message.Content})
				receivedMessage = true
			}
		}
		if err != nil {
			return "", err
		}
	}
	if !receivedMessage {
		return "", errors.New("stream ended without a final message")
	}
	const reason = "completed"
	if _, err := a.session.Append(EventStepEnd, map[string]any{"reason": reason}); err != nil {
		return "", err
	}
	return reason, nil
}

// AgentRegistry holds the live agents for one plugin mount.
type AgentRegistry struct {
	mu     sync.RWMutex
	agents map[string]*Agent
}

func NewAgentRegistry() *AgentRegistry {
	return &AgentRegistry{agents: make(map[string]*Agent)}
}

func (r *AgentRegistry) Create(id string, session *Session, model Model) (*Agent, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.agents[id]; exists {
		return nil, ErrAgentExists
	}
	agent := NewAgent(session, model)
	r.agents[id] = agent
	return agent, nil
}

func (r *AgentRegistry) Get(id string) (*Agent, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	agent, ok := r.agents[id]
	return agent, ok
}

func AgentLoopPlugin(ctx *Context) error {
	_, err := Provide(ctx, AgentsKey, NewAgentRegistry())
	return err
}
