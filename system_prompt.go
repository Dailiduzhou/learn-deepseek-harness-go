package harness

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
)

const (
	DefaultIdentity    = "You are mini-dsh, a small agent harness."
	RuntimeContextKind = "runtime-context"
)

var (
	ErrPromptVariableExists = errors.New("prompt variable already set")
	ErrPromptVariableUnset  = errors.New("prompt variable is unknown or unset")
	SystemPromptKey         = NewServiceKey[*SystemPrompt]("system_prompt")
	promptVariable          = regexp.MustCompile(`\{\{([\p{L}\p{N}_]+)\}\}`)
)

type AssembleContext struct {
	Tools *ToolScope
}

type PromptAssembly struct {
	System         string
	Tools          []ToolSchema
	RuntimeContext string
}

type SectionProvider func(ac AssembleContext) string
type ContextProvider func(ac AssembleContext) string
type ToolSchemaProvider func(ac AssembleContext) []ToolSchema

type promptEntry struct {
	name   string
	order  int
	seq    uint64
	render func(AssembleContext) string
}

type SystemPrompt struct {
	mu                 sync.RWMutex
	seq                uint64
	sections, contexts []promptEntry
	variables          map[string]any
	tools              []*ToolSchemaProvider
}

func NewSystemPrompt() *SystemPrompt {
	return &SystemPrompt{variables: make(map[string]any)}
}

func (p *SystemPrompt) register(entries *[]promptEntry, name string, render func(AssembleContext) string, order int) func() {
	p.mu.Lock()
	p.seq++
	seq := p.seq
	*entries = append(*entries, promptEntry{name, order, seq, render})
	p.mu.Unlock()
	return sync.OnceFunc(func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		*entries = slices.DeleteFunc(*entries, func(e promptEntry) bool { return e.seq == seq })
	})
}

func (p *SystemPrompt) Section(name, text string, order int) func() {
	return p.SectionFunc(name, func(AssembleContext) string { return text }, order)
}

func (p *SystemPrompt) SectionFunc(name string, fn SectionProvider, order int) func() {
	return p.register(&p.sections, name, fn, order)
}

func (p *SystemPrompt) Context(name string, provider ContextProvider, order int) func() {
	return p.register(&p.contexts, name, provider, order)
}

// Variable reserves name even when value is nil. Unset values fail only when referenced.
func (p *SystemPrompt) Variable(name string, value any) (func(), error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, exists := p.variables[name]; exists {
		return nil, ErrPromptVariableExists
	}
	p.variables[name] = value
	return sync.OnceFunc(func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		delete(p.variables, name)
	}), nil
}

func (p *SystemPrompt) Tools(provider ToolSchemaProvider) func() {
	return registerEntry(&p.mu, &p.tools, provider)
}

func sortPromptEntries(entries []promptEntry) {
	slices.SortFunc(entries, func(a, b promptEntry) int {
		if a.order != b.order {
			return cmp.Compare(a.order, b.order)
		}
		return cmp.Compare(a.seq, b.seq)
	})
}

func interpolateSection(text string, variables map[string]any) (string, error) {
	var err error
	rendered := promptVariable.ReplaceAllStringFunc(text, func(match string) string {
		if err != nil {
			return ""
		}
		name := match[2 : len(match)-2]
		if variables[name] == nil {
			err = fmt.Errorf("%w: %q", ErrPromptVariableUnset, name)
			return ""
		}
		return fmt.Sprint(variables[name])
	})
	return rendered, err
}

// Assemble takes one snapshot so providers can change future assemblies safely.
func (p *SystemPrompt) Assemble(ac AssembleContext) (PromptAssembly, error) {
	p.mu.RLock()
	sections, contexts := slices.Clone(p.sections), slices.Clone(p.contexts)
	variables, providers := maps.Clone(p.variables), slices.Clone(p.tools)
	p.mu.RUnlock()

	sortPromptEntries(sections)
	var system, runtime []string
	for _, section := range sections {
		text, err := interpolateSection(section.render(ac), variables)
		if err != nil {
			return PromptAssembly{}, err
		}
		if text != "" {
			system = append(system, text)
		}
	}
	sortPromptEntries(contexts)
	for _, entry := range contexts {
		if text := entry.render(ac); text != "" {
			runtime = append(runtime, text)
		}
	}
	var tools []ToolSchema
	for _, provider := range providers {
		for _, schema := range (*provider)(ac) {
			schema.Params = maps.Clone(schema.Params)
			tools = append(tools, schema)
		}
	}
	return PromptAssembly{
		System:         strings.Join(system, "\n\n"),
		Tools:          tools,
		RuntimeContext: strings.Join(runtime, "\n"),
	}, nil
}

func IsSnapshot(event SessionEvent) bool {
	return event.Type == EventUserMessage && event.Payload["kind"] == RuntimeContextKind
}

func LatestSnapshot(session *Session) (string, bool) {
	for _, event := range slices.Backward(session.Log()) {
		if IsSnapshot(event) {
			content, _ := event.Payload["content"].(string)
			return content, true
		}
	}
	return "", false
}

func SystemPromptPlugin(ctx *Context) error {
	prompt := NewSystemPrompt()
	if _, err := ctx.Effect(prompt.Section("harness:identity", DefaultIdentity, -100), "identity"); err != nil {
		return err
	}
	bridge := prompt.Tools(func(ac AssembleContext) []ToolSchema {
		if ac.Tools == nil {
			return nil
		}
		return ac.Tools.Schemas()
	})
	if _, err := ctx.Effect(bridge, "tool schemas"); err != nil {
		return err
	}
	_, err := Provide(ctx, SystemPromptKey, prompt)
	return err
}
