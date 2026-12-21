package harness

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// Turn and step boundaries describe the log without changing the surface.
const (
	EventTurnStart     = "turn/start"
	EventTurnEnd       = "turn/end"
	EventStepStart     = "step/start"
	EventStepEnd       = "step/end"
	EventRequestHeader = "request/header"
	EventToolCall      = "tool/call"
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
	tools   *ToolScope
	prompt  *SystemPrompt
	inbox   *Inbox

	mu       sync.Mutex
	model    Model
	status   AgentStatus
	stepWake bool
	aborted  atomic.Bool
}

type AgentOption func(*Agent)

func WithTools(scope *ToolScope) AgentOption {
	return func(a *Agent) { a.tools = scope }
}

func WithSystemPrompt(prompt *SystemPrompt) AgentOption {
	return func(a *Agent) { a.prompt = prompt }
}

func NewAgent(session *Session, model Model, opts ...AgentOption) *Agent {
	a := &Agent{session: session, model: model, inbox: NewInbox(), status: AgentStatusIdle}
	for _, opt := range opts {
		opt(a)
	}
	return a
}

func (a *Agent) Session() *Session { return a.session }

func (a *Agent) Inbox() *Inbox { return a.inbox }

// Cancel asks the current turn to stop after any dispatched batch finishes.
func (a *Agent) Cancel() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.inbox.Clear()
	a.stepWake = false
	a.aborted.Store(true)
}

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

func (a *Agent) Send(ctx context.Context, text string) error {
	return a.SendTo(ctx, text, InboxTargetNextTurn, true)
}

func (a *Agent) Followup(ctx context.Context, text string) error {
	return a.SendTo(ctx, text, InboxTargetNextTurn, true)
}

func (a *Agent) Steer(ctx context.Context, text string) error {
	return a.SendTo(ctx, text, InboxTargetNextStep, true)
}

func (a *Agent) Inject(text string) error {
	return a.SendTo(context.Background(), text, InboxTargetNextStep, false)
}

// SendTo queues input. Only the caller waking an idle agent runs the loop.
func (a *Agent) SendTo(ctx context.Context, text string, target InboxTarget, wakeup bool) error {
	a.mu.Lock()
	// A canceled batch is still unwinding. Don't let it restart the agent.
	if a.status == AgentStatusRunning && a.aborted.Load() && target == InboxTargetNextTurn && wakeup {
		a.mu.Unlock()
		return ErrAgentBusy
	}
	if err := a.inbox.Insert(target, map[string]any{"content": text}); err != nil {
		a.mu.Unlock()
		return err
	}
	if wakeup && target == InboxTargetNextStep {
		a.stepWake = true
	}
	if !wakeup || a.status == AgentStatusRunning {
		a.mu.Unlock()
		return nil
	}
	a.status = AgentStatusRunning
	a.aborted.Store(false)
	a.mu.Unlock()
	return a.drain(ctx)
}

func (a *Agent) drain(ctx context.Context) (err error) {
	defer func() {
		if err != nil {
			a.mu.Lock()
			a.status = AgentStatusIdle
			a.mu.Unlock()
		}
	}()
	for {
		if err := a.turn(ctx); err != nil {
			return err
		}
		// Steer can arrive during turn/end, after the last step recheck.
		// Inject alone must stay parked. Decide and go idle under SendTo's lock.
		a.mu.Lock()
		if !a.inbox.Has(InboxTargetNextTurn) && !a.stepWake {
			a.status = AgentStatusIdle
			a.mu.Unlock()
			return nil
		}
		a.aborted.Store(false)
		a.mu.Unlock()
	}
}

func (a *Agent) turn(ctx context.Context) error {
	if _, err := a.session.Append(EventTurnStart, nil); err != nil {
		return err
	}
	target := InboxTargetNextTurn
	for {
		reason, err := a.step(ctx, target)
		if err != nil {
			return err
		}
		target = InboxTargetNextStep
		if reason == "aborted" || (reason != "" && !a.inbox.Has(InboxTargetNextStep)) {
			break
		}
	}
	_, err := a.session.Append(EventTurnEnd, nil)
	return err
}

func (a *Agent) step(ctx context.Context, target InboxTarget) (string, error) {
	if _, err := a.session.Append(EventStepStart, nil); err != nil {
		return "", err
	}
	a.mu.Lock()
	messages := a.inbox.Claim(target)
	a.stepWake = false
	a.mu.Unlock()
	for _, msg := range messages {
		if _, err := a.session.Append(EventUserMessage, msg); err != nil {
			return "", err
		}
	}
	var req ModelRequest
	header := make(map[string]any)
	if a.prompt != nil {
		assembly, err := a.prompt.Assemble(AssembleContext{Tools: a.tools})
		if err != nil {
			return "", err
		}
		if content := assembly.RuntimeContext; content != "" {
			if latest, _ := LatestSnapshot(a.session); content != latest {
				if _, err := a.session.Append(EventUserMessage, map[string]any{
					"content": content, "kind": RuntimeContextKind,
				}); err != nil {
					return "", err
				}
			}
		}
		req.System, req.Tools = assembly.System, assembly.Tools
		header["system"] = req.System
	}
	req.History = a.session.DeriveToolMessages()
	req.Messages = textMessages(req.History)
	header["messages"] = len(req.Messages)
	if a.prompt == nil && a.tools != nil {
		req.Tools = a.tools.Schemas()
	}
	if a.prompt != nil || a.tools != nil {
		names := make([]string, len(req.Tools))
		for i, schema := range req.Tools {
			names[i] = schema.Name
		}
		header["tools"] = names
	}
	if _, err := a.session.Append(EventRequestHeader, header); err != nil {
		return "", err
	}

	a.mu.Lock()
	model := a.model
	a.mu.Unlock()
	receivedMessage := false
	var calls []ToolCall
	for event, err := range model(ctx, req) {
		if err != nil {
			return "", err
		}
		switch event.Kind {
		case StreamEventChunk:
			_, err = a.session.Append(EventAssistantChunk, map[string]any{"text": event.Chunk})
		case StreamEventMessage:
			if event.Message != nil {
				payload := map[string]any{"content": event.Message.Content}
				calls = nil
				if event.ToolCalls != nil && len(*event.ToolCalls) > 0 {
					calls = cloneToolCalls(*event.ToolCalls)
					payload["tool_calls"] = calls
				}
				_, err = a.session.Append(EventAssistantMessage, payload)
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
	if len(calls) == 0 {
		_, err := a.session.Append(EventStepEnd, map[string]any{"reason": "completed"})
		return "completed", err
	}
	if err := executeToolCalls(ctx, a.session, a.tools, calls, a.aborted.Load); err != nil {
		return "", err
	}
	if a.aborted.Load() || ctx.Err() != nil {
		_, err := a.session.Append(EventStepEnd, map[string]any{"reason": "aborted"})
		return "aborted", err
	}
	_, err := a.session.Append(EventStepEnd, map[string]any{"reason": nil})
	return "", err
}

// AgentRegistry holds the live agents for one plugin mount.
type AgentRegistry struct {
	mu     sync.RWMutex
	agents map[string]*Agent
}

func NewAgentRegistry() *AgentRegistry {
	return &AgentRegistry{agents: make(map[string]*Agent)}
}

func (r *AgentRegistry) Create(id string, session *Session, model Model, opts ...AgentOption) (*Agent, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.agents[id]; exists {
		return nil, ErrAgentExists
	}
	agent := NewAgent(session, model, opts...)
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
