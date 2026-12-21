package harness

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

var (
	ErrUnknownPatchID     = errors.New("patch for unknown id names no plugin")
	ErrDuplicateEntryID   = errors.New("duplicate entry ID")
	ErrUnknownPlugin      = errors.New("unknown plugin")
	ErrRowsNeverActivated = errors.New("rows never activated")

	PrimaryAgentKey = NewServiceKey[*Agent]("agent")
	OwnerKey        = NewServiceKey[JobOwner]("owner")
)

// EntryPatch names a plugin on insertion. Later patches replace its config
// or remove the row by ID.
type EntryPatch struct {
	ID       string
	Name     string
	Config   map[string]any
	Disabled bool
}

type EntryRow struct {
	ID     string
	Name   string
	Config map[string]any
}

func cloneConfig(cfg map[string]any) map[string]any {
	if cfg == nil {
		return map[string]any{}
	}
	return maps.Clone(cfg)
}

// ApplyLayers preserves the position and plugin name of each surviving row.
func ApplyLayers(layers ...[]EntryPatch) ([]EntryRow, error) {
	rows := []EntryRow{}
	for _, layer := range layers {
		for _, patch := range layer {
			i := slices.IndexFunc(rows, func(row EntryRow) bool { return row.ID == patch.ID })
			switch {
			case patch.Disabled:
				if i >= 0 {
					rows = slices.Delete(rows, i, i+1)
				}
			case i >= 0:
				rows[i].Config = cloneConfig(patch.Config)
			case patch.Name == "":
				return nil, fmt.Errorf("%w: %q", ErrUnknownPatchID, patch.ID)
			default:
				rows = append(rows, EntryRow{ID: patch.ID, Name: patch.Name, Config: cloneConfig(patch.Config)})
			}
		}
	}
	return rows, nil
}

// ServiceRequirement lets a factory depend on services of different Go types.
type ServiceRequirement struct {
	Name    string
	Present func(*Context) bool
}

func RequireService[T any](key ServiceKey[T]) ServiceRequirement {
	return ServiceRequirement{
		Name:    key.Name(),
		Present: func(ctx *Context) bool { _, ok := Use(ctx, key); return ok },
	}
}

type PluginFactory struct {
	Requires []ServiceRequirement
	Build    func(config map[string]any) (func(*Context) error, error)
}

// MountEntries checks availability at the start of each round. On failure it
// disposes the fibers mounted by this call in reverse activation order.
func MountEntries(ctx *Context, entries []EntryRow, plugins map[string]PluginFactory) (map[string]*Fiber, error) {
	fibers := make(map[string]*Fiber, len(entries))
	for _, row := range entries {
		if _, exists := fibers[row.ID]; exists {
			return nil, fmt.Errorf("%w: %q", ErrDuplicateEntryID, row.ID)
		}
		fibers[row.ID] = nil
	}
	if plugins == nil {
		plugins = DefaultPlugins()
	}
	for _, row := range entries {
		if _, ok := plugins[row.Name]; !ok {
			return nil, fmt.Errorf("%w: %q", ErrUnknownPlugin, row.Name)
		}
	}

	pending := slices.Clone(entries)
	var mounted []*Fiber
	defer func() {
		for _, fiber := range slices.Backward(mounted) {
			fiber.Dispose()
		}
	}()

	for len(pending) > 0 {
		var ready []EntryRow
		remaining := pending[:0]
		var waits []string
		for _, row := range pending {
			var missing []string
			for _, req := range plugins[row.Name].Requires {
				if !req.Present(ctx) {
					missing = append(missing, req.Name)
				}
			}
			if len(missing) == 0 {
				ready = append(ready, row)
			} else {
				remaining = append(remaining, row)
				waits = append(waits, fmt.Sprintf("'%s' waits on %s", row.ID, strings.Join(missing, ", ")))
			}
		}
		if len(ready) == 0 {
			return nil, fmt.Errorf("%w: %s", ErrRowsNeverActivated, strings.Join(waits, "; "))
		}
		for _, row := range ready {
			apply, err := plugins[row.Name].Build(row.Config)
			if err != nil {
				return nil, err
			}
			fiber, err := ctx.Plugin(row.ID, apply)
			if err != nil {
				return nil, err
			}
			mounted = append(mounted, fiber)
			fibers[row.ID] = fiber
		}
		pending = remaining
	}
	mounted = nil // The caller now owns the fibers.
	return fibers, nil
}

func fixedPlugin(apply func(*Context) error, requires ...ServiceRequirement) PluginFactory {
	return PluginFactory{
		Requires: requires,
		Build:    func(map[string]any) (func(*Context) error, error) { return apply, nil },
	}
}

// DefaultPlugins returns a fresh table so a caller can replace or add factories.
func DefaultPlugins() map[string]PluginFactory {
	tools := RequireService(ToolsKey)
	prompt := RequireService(SystemPromptKey)
	llm := RequireService(LLMKey)
	owner := RequireService(OwnerKey)
	return map[string]PluginFactory{
		"session-log":   fixedPlugin(SessionLogPlugin),
		"tools":         fixedPlugin(ToolsPlugin),
		"system-prompt": fixedPlugin(SystemPromptPlugin),
		"skills":        fixedPlugin(SkillsPlugin, prompt, tools),
		"memory-fs":     {Build: buildMemoryFS},
		"argv-sandbox":  {Build: buildArgvSandbox},
		"sandboxed-echo-shell": {
			Requires: []ServiceRequirement{RequireService(SandboxKey)},
			Build:    buildEchoShell,
		},
		"llm":              fixedPlugin(LLMPlugin),
		"capability-tools": fixedPlugin(CapabilityToolsPlugin, tools),
		"jobs":             fixedPlugin(JobsPlugin),
		"agent-loop":       fixedPlugin(AgentLoopPlugin),
		"subagents":        fixedPlugin(SubagentPlugin),
		"scripted-llm":     {Requires: []ServiceRequirement{llm}, Build: buildScriptedLLM},
		"agent": {
			Requires: []ServiceRequirement{RequireService(SessionsKey), RequireService(AgentsKey), llm, tools, prompt},
			Build:    buildPrimaryAgent,
		},
		"job-tools": fixedPlugin(func(ctx *Context) error {
			return JobToolsPlugin(MustUse(ctx, OwnerKey))(ctx)
		}, RequireService(JobsKey), owner, tools),
		"subagent-tools": fixedPlugin(func(ctx *Context) error {
			return SubagentToolsPlugin(MustUse(ctx, OwnerKey))(ctx)
		}, RequireService(SubagentsKey), owner, tools),
	}
}

func buildMemoryFS(config map[string]any) (func(*Context) error, error) {
	files, ok := config["files"].(map[string]string)
	if !ok && config["files"] != nil {
		return nil, errors.New("memory-fs: files must be a map[string]string")
	}
	return ProvidePlugin[FileSystem](FileSystemKey, NewMemoryFileSystem(files)), nil
}

func buildArgvSandbox(config map[string]any) (func(*Context) error, error) {
	policies, ok := config["policies"].([]string)
	if !ok && config["policies"] != nil {
		return nil, errors.New("argv-sandbox: policies must be a []string")
	}
	return ProvidePlugin[SandboxProvider](SandboxKey, NewArgvRewriteSandbox(policies...)), nil
}

func buildEchoShell(config map[string]any) (func(*Context) error, error) {
	policy, ok := config["policy"].(string)
	if !ok {
		return nil, errors.New("sandboxed-echo-shell: policy must be a string")
	}
	return func(ctx *Context) error {
		shell := NewSandboxedShellExecutor(EchoShellExecutor{}, MustUse(ctx, SandboxKey), policy)
		_, err := Provide[ShellExecutor](ctx, ShellKey, shell)
		return err
	}, nil
}

func buildScriptedLLM(config map[string]any) (func(*Context) error, error) {
	name, ok := config["name"].(string)
	if !ok {
		return nil, errors.New("scripted-llm: name must be a string")
	}
	var responses []ScriptedResponse
	switch v := config["responses"].(type) {
	case nil:
	case []ScriptedResponse:
		responses = v
	case []string:
		for _, text := range v {
			responses = append(responses, ScriptedResponse{Text: text})
		}
	default:
		return nil, errors.New("scripted-llm: responses must be []ScriptedResponse or []string")
	}
	return func(ctx *Context) error {
		model := NewScriptedModelWithResponses(responses...)
		undo, err := MustUse(ctx, LLMKey).Register(name, model.Stream)
		if err != nil {
			return err
		}
		if _, err := ctx.Effect(undo, "scripted adapter"); err != nil {
			undo()
			return err
		}
		return nil
	}, nil
}

func buildPrimaryAgent(config map[string]any) (func(*Context) error, error) {
	agentID, _ := config["agent"].(string)
	sessionID, _ := config["session"].(string)
	modelName, _ := config["model"].(string)
	if agentID == "" || sessionID == "" || modelName == "" {
		return nil, errors.New("agent: agent, session and model must be non-empty strings")
	}
	return func(ctx *Context) error {
		session, err := MustUse(ctx, SessionsKey).Create(sessionID)
		if err != nil {
			return err
		}
		model := MustUse(ctx, LLMKey).Model(modelName)
		scope := MustUse(ctx, ToolsKey).Scope(agentID)
		prompt := MustUse(ctx, SystemPromptKey)
		agent, err := MustUse(ctx, AgentsKey).Create(agentID, session, model, WithTools(scope), WithSystemPrompt(prompt))
		if err != nil {
			return err
		}
		if _, err := Provide(ctx, PrimaryAgentKey, agent); err != nil {
			return err
		}
		_, err = Provide(ctx, OwnerKey, JobOwner{ID: agentID, Agent: agent})
		return err
	}, nil
}

// MiniBase describes the full harness with an empty scripted response queue.
func MiniBase() []EntryPatch {
	return []EntryPatch{
		{ID: "sessions", Name: "session-log"},
		{ID: "tools", Name: "tools"},
		{ID: "system-prompt", Name: "system-prompt"},
		{ID: "skills", Name: "skills"},
		{ID: "fs", Name: "memory-fs"},
		{ID: "sandbox", Name: "argv-sandbox", Config: map[string]any{"policies": []string{"echo-only"}}},
		{ID: "shell", Name: "sandboxed-echo-shell", Config: map[string]any{"policy": "echo-only"}},
		{ID: "llm", Name: "llm"},
		{ID: "capability-tools", Name: "capability-tools"},
		{ID: "jobs", Name: "jobs"},
		{ID: "agents", Name: "agent-loop"},
		{ID: "subagents", Name: "subagents"},
		{ID: "model", Name: "scripted-llm", Config: map[string]any{"name": "scripted", "responses": []ScriptedResponse{}}},
		{ID: "agent", Name: "agent", Config: map[string]any{"agent": "a1", "session": "s1", "model": "scripted"}},
		{ID: "job-tools", Name: "job-tools"},
		{ID: "subagent-tools", Name: "subagent-tools"},
	}
}

// Boot applies the supplied layers and mounts their rows on a new context.
func Boot(layers ...[]EntryPatch) (*Context, map[string]*Fiber, error) {
	entries, err := ApplyLayers(layers...)
	if err != nil {
		return nil, nil, err
	}
	ctx := NewContext()
	fibers, err := MountEntries(ctx, entries, nil)
	if err != nil {
		return nil, nil, err
	}
	return ctx, fibers, nil
}
