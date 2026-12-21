package harness

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
)

const SkillCatalogHeader = "skills, load with the skill tool before use:"

var SkillsKey = NewServiceKey[*SkillRegistry]("skills")

type SkillSummary struct {
	Name        string
	Description string
}

type SkillEntry struct {
	Name        string
	Description string
	Body        string
}

// SkillProvider lists summaries in catalog order and loads bodies on demand.
// List and Get may be called concurrently.
type SkillProvider interface {
	List() []SkillSummary
	Get(name string) (string, bool)
}

type SkillRegistry struct {
	mu     sync.RWMutex
	layers []*SkillProvider
}

func NewSkillRegistry() *SkillRegistry {
	return &SkillRegistry{}
}

func (r *SkillRegistry) Register(provider SkillProvider) func() {
	return sync.OnceFunc(registerEntry(&r.mu, &r.layers, provider))
}

// Snapshot the registrations so provider callbacks run outside the lock.
func (r *SkillRegistry) snapshot() []*SkillProvider {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return slices.Clone(r.layers)
}

// Catalog keeps each name's first position and its latest description.
func (r *SkillRegistry) Catalog() []SkillSummary {
	var catalog []SkillSummary
	positions := make(map[string]int)
	for _, layer := range r.snapshot() {
		for _, summary := range (*layer).List() {
			if i, seen := positions[summary.Name]; seen {
				catalog[i] = summary
				continue
			}
			positions[summary.Name] = len(catalog)
			catalog = append(catalog, summary)
		}
	}
	return catalog
}

func (r *SkillRegistry) Get(name string) (string, bool) {
	for _, layer := range slices.Backward(r.snapshot()) {
		if body, ok := (*layer).Get(name); ok {
			return body, true
		}
	}
	return "", false
}

func (r *SkillRegistry) CatalogText() string {
	catalog := r.Catalog()
	if len(catalog) == 0 {
		return ""
	}
	lines := make([]string, len(catalog))
	for i, s := range catalog {
		lines[i] = "- " + s.Name + ": " + s.Description
	}
	return SkillCatalogHeader + "\n" + strings.Join(lines, "\n")
}

type MemorySkillProvider struct {
	summaries []SkillSummary
	bodies    map[string]string
}

func NewMemorySkillProvider(entries ...SkillEntry) *MemorySkillProvider {
	p := &MemorySkillProvider{
		summaries: make([]SkillSummary, len(entries)),
		bodies:    make(map[string]string, len(entries)),
	}
	for i, entry := range entries {
		p.summaries[i] = SkillSummary{entry.Name, entry.Description}
		p.bodies[entry.Name] = entry.Body
	}
	return p
}

func (p *MemorySkillProvider) List() []SkillSummary {
	return slices.Clone(p.summaries)
}

func (p *MemorySkillProvider) Get(name string) (string, bool) {
	body, ok := p.bodies[name]
	return body, ok
}

func SkillsPlugin(ctx *Context) error {
	prompt, ok := Use(ctx, SystemPromptKey)
	if !ok {
		return errors.New("skills requires the system_prompt service")
	}
	tools, ok := Use(ctx, ToolsKey)
	if !ok {
		return errors.New("skills requires the tools service")
	}

	skills := NewSkillRegistry()
	removeCatalog := prompt.Context("skills", func(AssembleContext) string {
		return skills.CatalogText()
	}, 100)
	if _, err := ctx.Effect(removeCatalog, "skill catalog"); err != nil {
		removeCatalog()
		return err
	}

	undo, err := tools.Register(ToolDefinition{
		Name:              "skill",
		Description:       "Load the full instructions for one skill from the catalog.",
		Params:            map[string]string{"name": "the skill's name, exactly as the catalog lists it"},
		IsConcurrencySafe: true,
		Execute: func(_ context.Context, args map[string]any) (string, error) {
			name, _ := args["name"].(string)
			body, ok := skills.Get(name)
			if !ok {
				return "", fmt.Errorf("unknown skill %q", name)
			}
			return body, nil
		},
	})
	if err != nil {
		return err
	}
	if _, err := ctx.Effect(undo, "skill tool"); err != nil {
		undo()
		return err
	}
	_, err = Provide(ctx, SkillsKey, skills)
	return err
}
