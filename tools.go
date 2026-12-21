package harness

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
)

var (
	ErrToolExists = errors.New("tool already registered in this layer")
	ToolsKey      = NewServiceKey[*ToolRegistry]("tools")
)

type PreDecision string

const (
	DecisionAllow PreDecision = "allow"
	DecisionAsk   PreDecision = "ask"
	DecisionDeny  PreDecision = "deny"
	DecisionNone  PreDecision = ""
)

type ToolDefinition struct {
	Name        string
	Description string
	Params      map[string]string
	Execute     func(ctx context.Context, args map[string]any) (string, error)
	// IsConcurrencySafe opts this tool into parallel execution with other safe tools.
	IsConcurrencySafe bool
}

type ToolResult struct {
	CallID  string `json:"call_id"`
	Name    string `json:"name"`
	IsError bool   `json:"is_error"`
	Content string `json:"content"`
}

func (r ToolResult) Payload() map[string]any {
	return map[string]any{"call_id": r.CallID, "name": r.Name, "is_error": r.IsError, "content": r.Content}
}

type PreHook func(ctx context.Context, call ToolCall) PreDecision
type Asker func(ctx context.Context, call ToolCall) bool
type Guard func(ctx context.Context, call ToolCall) string
type PostHook func(ctx context.Context, call ToolCall, result ToolResult) *ToolResult

type restriction struct {
	scope   string
	allowed map[string]struct{}
}

type toolLayer struct {
	order []string
	tools map[string]*ToolDefinition
}

// ToolRegistry owns ordered layers of definitions and the hooks shared by all scopes.
type ToolRegistry struct {
	mu           sync.RWMutex
	layers       map[string]toolLayer
	restrictions []*restriction
	pre          []*PreHook
	guards       []*Guard
	post         []*PostHook
	asker        Asker
}

func NewToolRegistry() *ToolRegistry {
	return &ToolRegistry{layers: make(map[string]toolLayer)}
}

func (r *ToolRegistry) Register(tool ToolDefinition) (func(), error) {
	return r.RegisterInScope("", tool)
}

func (r *ToolRegistry) RegisterInScope(scope string, tool ToolDefinition) (func(), error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	layer := r.layers[scope]
	if layer.tools[tool.Name] != nil {
		return nil, ErrToolExists
	}
	if layer.tools == nil {
		layer.tools = make(map[string]*ToolDefinition)
	}
	tool.Params = maps.Clone(tool.Params)
	layer.tools[tool.Name] = &tool
	layer.order = append(layer.order, tool.Name)
	r.layers[scope] = layer
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		layer := r.layers[scope]
		if layer.tools[tool.Name] != &tool {
			return
		}
		delete(layer.tools, tool.Name)
		i := slices.Index(layer.order, tool.Name)
		layer.order = slices.Delete(layer.order, i, i+1)
		if len(layer.order) == 0 {
			delete(r.layers, scope)
		} else {
			r.layers[scope] = layer
		}
	}, nil
}

// Each entry has its own identity, even when the same callback is mounted twice.
func registerEntry[T any](mu *sync.RWMutex, list *[]*T, entry T) func() {
	mu.Lock()
	*list = append(*list, &entry)
	mu.Unlock()
	return func() {
		mu.Lock()
		defer mu.Unlock()
		if i := slices.Index(*list, &entry); i >= 0 {
			*list = slices.Delete(*list, i, i+1)
		}
	}
}

func (r *ToolRegistry) Restrict(names []string, scope string) func() {
	allowed := make(map[string]struct{}, len(names))
	for _, name := range names {
		allowed[name] = struct{}{}
	}
	return registerEntry(&r.mu, &r.restrictions, restriction{scope, allowed})
}

func (r *ToolRegistry) Pre(hook PreHook) func() {
	return registerEntry(&r.mu, &r.pre, hook)
}

func (r *ToolRegistry) Guard(check Guard) func() {
	return registerEntry(&r.mu, &r.guards, check)
}

func (r *ToolRegistry) Post(hook PostHook) func() {
	return registerEntry(&r.mu, &r.post, hook)
}

func (r *ToolRegistry) SetAsker(asker Asker) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.asker = asker
}

// lookup resolves the same visibility rules for schemas and calls under r.mu.
func (r *ToolRegistry) lookup(scope, name string) *ToolDefinition {
	for _, rule := range r.restrictions {
		if rule.scope != "" && rule.scope != scope {
			continue
		}
		if _, ok := rule.allowed[name]; !ok {
			return nil
		}
	}
	if tool := r.layers[scope].tools[name]; tool != nil {
		return tool
	}
	return r.layers[""].tools[name]
}

// Registered definitions are immutable. Removal only changes future lookups.
func (r *ToolRegistry) resolve(call ToolCall, scope string) *ToolDefinition {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.lookup(scope, call.Name)
}

// IsSafe treats unknown and restricted tools as exclusive.
func (r *ToolRegistry) IsSafe(call ToolCall, scope string) bool {
	return r.resolve(call, scope).safe()
}

func (tool *ToolDefinition) safe() bool {
	return tool != nil && tool.IsConcurrencySafe
}

func (r *ToolRegistry) Schemas(scope string) []ToolSchema {
	r.mu.RLock()
	defer r.mu.RUnlock()
	global, local := r.layers[""], r.layers[scope]
	schemas := make([]ToolSchema, 0, len(global.order))
	add := func(name string) {
		if tool := r.lookup(scope, name); tool != nil {
			schemas = append(schemas, ToolSchema{Name: name, Description: tool.Description, Params: maps.Clone(tool.Params)})
		}
	}
	for _, name := range global.order {
		add(name)
	}
	for _, name := range local.order {
		if global.tools[name] == nil {
			add(name)
		}
	}
	return schemas
}

func toolFailure(call ToolCall, content string) ToolResult {
	return ToolResult{CallID: call.ID, Name: call.Name, IsError: true, Content: content}
}

func unknownTool(call ToolCall) ToolResult {
	return toolFailure(call, fmt.Sprintf("unknown tool %q", call.Name))
}

type toolHooks struct {
	pre    []*PreHook
	asker  Asker
	guards []*Guard
	post   []*PostHook
}

func (r *ToolRegistry) hooksLocked() toolHooks {
	return toolHooks{slices.Clone(r.pre), r.asker, slices.Clone(r.guards), slices.Clone(r.post)}
}

// Execute takes one snapshot so callbacks can safely change future calls.
func (r *ToolRegistry) Execute(ctx context.Context, call ToolCall, scope string) ToolResult {
	r.mu.RLock()
	tool := r.lookup(scope, call.Name)
	hooks := r.hooksLocked()
	r.mu.RUnlock()
	return hooks.execute(ctx, call, tool)
}

func (h toolHooks) execute(ctx context.Context, call ToolCall, tool *ToolDefinition) ToolResult {
	result := h.runTool(ctx, call, tool)
	for _, hook := range h.post {
		result = reviewTool(ctx, call, result, *hook)
		result.CallID = call.ID
	}
	return result
}

func recoverToolPanic(call ToolCall, result *ToolResult) {
	if value := recover(); value != nil {
		*result = toolFailure(call, fmt.Sprintf("panic: %v", value))
	}
}

func (h toolHooks) runTool(ctx context.Context, call ToolCall, tool *ToolDefinition) (result ToolResult) {
	defer recoverToolPanic(call, &result)
	if tool == nil {
		return unknownTool(call)
	}
	decision := DecisionAllow
	for _, hook := range h.pre {
		vote := (*hook)(ctx, call)
		if vote == DecisionDeny || (vote == DecisionAsk && decision == DecisionAllow) {
			decision = vote
		}
	}
	if decision == DecisionDeny {
		return toolFailure(call, "denied before execution")
	}
	if decision == DecisionAsk && (h.asker == nil || !h.asker(ctx, call)) {
		return toolFailure(call, "approval was asked and not given")
	}
	for _, check := range h.guards {
		if reason := (*check)(ctx, call); reason != "" {
			return toolFailure(call, "denied: "+reason)
		}
	}

	args := cloneJSONValue(call.Args).(map[string]any)
	var missing, unknown []string
	for key := range tool.Params {
		if _, ok := args[key]; !ok {
			missing = append(missing, key)
		}
	}
	for key := range args {
		if _, ok := tool.Params[key]; !ok {
			unknown = append(unknown, key)
		}
	}
	if len(missing)+len(unknown) != 0 {
		slices.Sort(missing)
		slices.Sort(unknown)
		return toolFailure(call, fmt.Sprintf("invalid args: missing %v, unknown %v", missing, unknown))
	}
	output, err := tool.Execute(ctx, args)
	if err != nil {
		return toolFailure(call, err.Error())
	}
	return ToolResult{CallID: call.ID, Name: call.Name, Content: output}
}

// Recover each review separately so later hooks still see a failure.
func reviewTool(ctx context.Context, call ToolCall, result ToolResult, hook PostHook) (reviewed ToolResult) {
	defer recoverToolPanic(call, &reviewed)
	if replacement := hook(ctx, call, result); replacement != nil {
		return *replacement
	}
	return result
}

type ToolScope struct {
	registry *ToolRegistry
	id       string
}

func (r *ToolRegistry) Scope(scopeID string) *ToolScope {
	return &ToolScope{registry: r, id: scopeID}
}

func (s *ToolScope) Register(tool ToolDefinition) (func(), error) {
	return s.registry.RegisterInScope(s.id, tool)
}

func (s *ToolScope) Restrict(names []string) func() {
	return s.registry.Restrict(names, s.id)
}

func (s *ToolScope) Schemas() []ToolSchema {
	return s.registry.Schemas(s.id)
}

func (s *ToolScope) IsSafe(call ToolCall) bool {
	return s.registry.IsSafe(call, s.id)
}

func (s *ToolScope) resolve(call ToolCall) *ToolDefinition {
	return s.registry.resolve(call, s.id)
}

// Scheduled calls pin the definition during preparation but take hooks at dispatch.
func (s *ToolScope) executeResolved(ctx context.Context, call ToolCall, tool *ToolDefinition) ToolResult {
	s.registry.mu.RLock()
	hooks := s.registry.hooksLocked()
	s.registry.mu.RUnlock()
	return hooks.execute(ctx, call, tool)
}

func (s *ToolScope) Execute(ctx context.Context, call ToolCall) ToolResult {
	return s.registry.Execute(ctx, call, s.id)
}

func ToolsPlugin(ctx *Context) error {
	_, err := Provide(ctx, ToolsKey, NewToolRegistry())
	return err
}
