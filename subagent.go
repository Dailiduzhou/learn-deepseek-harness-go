package harness

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
)

type SubagentMode string

const (
	SubagentModeForeground SubagentMode = "foreground"
	SubagentModeBackground SubagentMode = "background"
)

var (
	ErrSubagentProviderExists   = errors.New("subagent provider already registered")
	ErrSubagentProviderNotFound = errors.New("no subagent provider registered")
	ErrUnknownSubagentMode      = errors.New("unknown subagent mode")
	SubagentsKey                = NewServiceKey[*SubagentRuntime]("subagents")
)

type SubagentRequest struct {
	ID   string
	Task string
}

// SubagentRun can be awaited directly or handed unchanged to the job registry.
type SubagentRun = JobRun

type SubagentProvider func(req SubagentRequest) (SubagentRun, error)

type SubagentRuntime struct {
	mu        sync.Mutex
	providers map[string]*SubagentProvider
	count     int
}

func NewSubagentRuntime() *SubagentRuntime {
	return &SubagentRuntime{providers: make(map[string]*SubagentProvider)}
}

func (r *SubagentRuntime) Register(name string, provider SubagentProvider) (func(), error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.providers[name]; ok {
		return nil, fmt.Errorf("%w: %q", ErrSubagentProviderExists, name)
	}
	r.providers[name] = &provider
	return sync.OnceFunc(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.providers[name] == &provider {
			delete(r.providers, name)
		}
	}), nil
}

func (r *SubagentRuntime) Start(name, task string) (SubagentRun, error) {
	r.mu.Lock()
	provider := r.providers[name]
	if provider == nil || *provider == nil {
		r.mu.Unlock()
		return SubagentRun{}, fmt.Errorf("%w: %q", ErrSubagentProviderNotFound, name)
	}
	r.count++
	id := fmt.Sprintf("sub-%d", r.count)
	r.mu.Unlock()

	return (*provider)(SubagentRequest{ID: id, Task: task})
}

func SubagentPlugin(ctx *Context) error {
	_, err := Provide(ctx, SubagentsKey, NewSubagentRuntime())
	return err
}

// InProcessSubagentProvider gives each task its own session, agent and tool scope.
func InProcessSubagentProvider(ctx *Context, modelFactory func() Model) SubagentProvider {
	return func(req SubagentRequest) (SubagentRun, error) {
		sessions, ok := Use(ctx, SessionsKey)
		if !ok || sessions == nil {
			return SubagentRun{}, errors.New("in-process subagent requires the sessions service")
		}
		agents, ok := Use(ctx, AgentsKey)
		if !ok || agents == nil {
			return SubagentRun{}, errors.New("in-process subagent requires the agents service")
		}
		tools, ok := Use(ctx, ToolsKey)
		if !ok || tools == nil {
			return SubagentRun{}, errors.New("in-process subagent requires the tools service")
		}
		opts := []AgentOption{WithTools(tools.Scope(req.ID))}
		if prompt, _ := Use(ctx, SystemPromptKey); prompt != nil {
			opts = append(opts, WithSystemPrompt(prompt))
		}
		childSession, err := sessions.Create(req.ID)
		if err != nil {
			return SubagentRun{}, err
		}
		child, err := agents.Create(req.ID, childSession, modelFactory(), opts...)
		if err != nil {
			return SubagentRun{}, err
		}

		childCtx, childCancel := context.WithCancel(context.Background())
		doneCh := make(chan struct{})
		var runErr error
		go func() {
			// Closing doneCh publishes runErr to every waiter.
			defer close(doneCh)
			defer childCancel()
			defer func() {
				if v := recover(); v != nil {
					runErr = fmt.Errorf("panic: %v", v)
				}
			}()
			runErr = child.Send(childCtx, req.Task)
		}()

		return SubagentRun{
			Cancel: func() {
				child.Cancel()
				childCancel()
			},
			Done: func() (JobStatus, string) {
				<-doneCh
				if runErr != nil {
					return JobStatusFailed, runErr.Error()
				}
				return JobStatusCompleted, ""
			},
			ReadOutput: func() string {
				for _, event := range slices.Backward(childSession.Log()) {
					if event.Type == EventAssistantMessage {
						if text, _ := event.Payload["content"].(string); text != "" {
							return text
						}
					}
				}
				return ""
			},
		}, nil
	}
}

func SubagentToolsPlugin(owner JobOwner) func(*Context) error {
	return func(ctx *Context) error {
		if owner.ID == "" {
			return errors.New("subagent tool requires a non-empty owner ID")
		}
		tools, ok := Use(ctx, ToolsKey)
		if !ok || tools == nil {
			return errors.New("subagent tool requires the tools service")
		}
		undo, err := tools.Scope(owner.ID).Register(ToolDefinition{
			Name:        "subagent",
			Description: "Delegate a task to a named provider and get the child's reply or a background job ID.",
			Params: map[string]string{
				"provider": "the provider name to delegate to",
				"task":     "the task, as one prompt for the child",
				"mode":     "'foreground' to wait for the answer, 'background' to run it as a wakeup job",
			},
			Execute: func(_ context.Context, args map[string]any) (string, error) {
				return delegateSubagent(ctx, owner, args)
			},
		})
		if err != nil {
			return err
		}
		if _, err := ctx.Effect(undo, "subagent tool"); err != nil {
			undo()
			return err
		}
		return nil
	}
}

func delegateSubagent(ctx *Context, owner JobOwner, args map[string]any) (string, error) {
	name, nameOK := args["provider"].(string)
	task, taskOK := args["task"].(string)
	rawMode, modeOK := args["mode"].(string)
	if !nameOK || !taskOK || !modeOK {
		return "", errors.New("provider, task and mode must be strings")
	}
	mode := SubagentMode(rawMode)
	if mode != SubagentModeForeground && mode != SubagentModeBackground {
		return "", fmt.Errorf("%w: %q", ErrUnknownSubagentMode, mode)
	}
	subagents, ok := Use(ctx, SubagentsKey)
	if !ok || subagents == nil {
		return "", errors.New("no provider mounted under 'subagents'")
	}
	if mode == SubagentModeForeground {
		started, err := subagents.Start(name, task)
		if err != nil {
			return "", err
		}
		if status, detail := started.Done(); status == JobStatusFailed {
			return "", errors.New("the subagent failed: " + detail)
		}
		if out := started.ReadOutput(); out != "" {
			return out, nil
		}
		return "(no reply)", nil
	}

	jobs, ok := Use(ctx, JobsKey)
	if !ok || jobs == nil {
		return "", errors.New("no jobs registry mounted; use mode 'foreground'")
	}
	id, err := jobs.Start("subagent", fmt.Sprintf("%s: %s", name, task), owner, func() (JobRun, error) {
		return subagents.Start(name, task)
	}, JobDeliveryWakeup)
	if err != nil {
		return "", err
	}
	return "started " + id, nil
}
