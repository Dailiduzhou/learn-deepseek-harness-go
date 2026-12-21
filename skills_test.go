package harness

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
)

type skillsFixture struct {
	ctx    *Context
	fiber  *Fiber
	prompt *SystemPrompt
	tools  *ToolRegistry
	skills *SkillRegistry
}

func mountSkills(t *testing.T) skillsFixture {
	t.Helper()
	prompt, ctx, _ := mountPrompt(t)
	tools, err := ctx.Plugin("tools", ToolsPlugin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tools.Dispose)
	fiber, err := ctx.Plugin("skills", SkillsPlugin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fiber.Dispose)
	return skillsFixture{ctx, fiber, prompt, MustUse(ctx, ToolsKey), MustUse(ctx, SkillsKey)}
}

func (f skillsFixture) agent(model Model) *Agent {
	return NewAgent(NewSession("skills", nil), model, WithTools(f.tools.Scope("")), WithSystemPrompt(f.prompt))
}

func skillCall(id, name string) ToolCall {
	return ToolCall{ID: id, Name: "skill", Args: map[string]any{"name": name}}
}

func TestSkillsCatalogInjectedBodyOnDemand(t *testing.T) {
	f := mountSkills(t)
	haiku := SkillEntry{"haiku", "answer as a haiku", "Write three lines of five, seven, and five syllables."}
	f.skills.Register(NewMemorySkillProvider(haiku, SkillEntry{"greet", "greet by name", "Say hello to Ada."}))
	f.prompt.Context("cwd", func(AssembleContext) string { return "cwd: /home/ada" }, 0)
	call := skillCall("1", "haiku")
	if !f.tools.IsSafe(call, "") {
		t.Fatal("skill should allow concurrent reads")
	}
	a := f.agent(toolScript(call))
	sendTurn(t, a, "write a poem")
	s := a.Session()
	const snapshot = "cwd: /home/ada\n" + SkillCatalogHeader + "\n- haiku: answer as a haiku\n- greet: greet by name"
	checkPromptLog(t, s, []string{DefaultIdentity, DefaultIdentity}, []string{snapshot})
	if got, _ := LatestSnapshot(s); strings.Contains(got, haiku.Body) {
		t.Fatal("snapshot leaked skill body")
	}
	checkOfferedTools(t, s, []any{"skill"}, []any{"skill"})
	checkToolResults(t, s, ToolResult{"1", "skill", false, haiku.Body})
	want := []Message{{RoleUser, "write a poem"}, {RoleUser, snapshot}, {RoleAssistant, ""}, {RoleTool, haiku.Body}, {RoleAssistant, "Done."}}
	if got := s.DeriveMessages(); !slices.Equal(got, want) {
		t.Fatalf("messages = %+v, want %+v", got, want)
	}
}

func TestSkillsCatalogReemitsOnProviderChange(t *testing.T) {
	f := mountSkills(t)
	f.skills.Register(NewMemorySkillProvider(SkillEntry{"greet", "greet by name", "Say hello."}))
	registerTool(t, f.tools, ToolDefinition{Name: "install", Execute: func(context.Context, map[string]any) (string, error) {
		f.skills.Register(NewMemorySkillProvider(SkillEntry{"deploy", "ship a release", "Run the release script."}))
		return "installed", nil
	}})
	a := f.agent(toolScript(ToolCall{ID: "1", Name: "install"}))
	sendTurn(t, a, "install deploy")
	const initial = SkillCatalogHeader + "\n- greet: greet by name"
	rows := []string{initial, initial + "\n- deploy: ship a release"}
	checkPromptLog(t, a.Session(), []string{DefaultIdentity, DefaultIdentity}, rows)
	a.SetModel(NewScriptedModel("OK").Stream)
	sendTurn(t, a, "again")
	checkPromptLog(t, a.Session(), []string{DefaultIdentity, DefaultIdentity, DefaultIdentity}, rows)
	checkHeaderCounts(t, a.Session(), 2, 5, 7)
}

func TestSkillsLayeringShadowsAndUndoes(t *testing.T) {
	f := mountSkills(t)
	f.skills.Register(NewMemorySkillProvider(
		SkillEntry{"greet", "greet plainly", "Say hello."},
		SkillEntry{"wave", "wave briefly", "Wave."},
	))
	drop := f.skills.Register(NewMemorySkillProvider(SkillEntry{"greet", "greet grandly", "Proclaim a hello."}))
	a := f.agent(toolScript(skillCall("1", "greet")))
	sendTurn(t, a, "greet")
	drop()
	drop()
	a.SetModel(toolScript(skillCall("2", "greet")))
	sendTurn(t, a, "greet again")
	checkPromptLog(t, a.Session(), []string{DefaultIdentity, DefaultIdentity, DefaultIdentity, DefaultIdentity}, []string{
		SkillCatalogHeader + "\n- greet: greet grandly\n- wave: wave briefly",
		SkillCatalogHeader + "\n- greet: greet plainly\n- wave: wave briefly",
	})
	checkToolResults(t, a.Session(), ToolResult{"1", "skill", false, "Proclaim a hello."}, ToolResult{"2", "skill", false, "Say hello."})
}

func TestSkillsUnknownSkillIsNormalResult(t *testing.T) {
	a := mountSkills(t).agent(toolScript(skillCall("1", "nope")))
	sendTurn(t, a, "load nope")
	checkToolResults(t, a.Session(), ToolResult{"1", "skill", true, "unknown skill \"nope\""})
	if got := promptEventTypes(a.Session()); len(got) < 2 || !slices.Equal(got[len(got)-2:], []string{"step/end", "turn/end"}) {
		t.Fatalf("events = %v", got)
	}
}

func TestSkillsEmptyCatalogShipsNothing(t *testing.T) {
	a := mountSkills(t).agent(NewScriptedModel("Hello.").Stream)
	sendTurn(t, a, "hi")
	checkPromptLog(t, a.Session(), []string{DefaultIdentity}, nil)
	if got := a.Session().DeriveMessages(); !slices.Equal(got, []Message{{RoleUser, "hi"}, {RoleAssistant, "Hello."}}) {
		t.Fatalf("messages = %+v", got)
	}
}

func TestSkillsPluginReversible(t *testing.T) {
	f := mountSkills(t)
	f.skills.Register(NewMemorySkillProvider(SkillEntry{"greet", "say hi", "Hello."}))
	ac := AssembleContext{Tools: f.tools.Scope("")}
	if got, err := f.prompt.Assemble(ac); err != nil || got.RuntimeContext == "" || len(got.Tools) != 1 || got.Tools[0].Name != "skill" {
		t.Fatalf("before unmount = %+v, %v", got, err)
	}
	f.fiber.Dispose()
	if _, ok := Use(f.ctx, SkillsKey); ok {
		t.Fatal("skills service survived unmount")
	}
	if got, err := f.prompt.Assemble(ac); err != nil || got.RuntimeContext != "" || len(got.Tools) != 0 {
		t.Fatalf("after unmount = %+v, %v", got, err)
	}
}

func TestSkillsProviderCopiesAndRegistrationIdentity(t *testing.T) {
	entries := []SkillEntry{{"greet", "say hi", "Hello."}}
	p := NewMemorySkillProvider(entries...)
	entries[0] = SkillEntry{}
	p.List()[0] = SkillSummary{}
	r := NewSkillRegistry()
	first := r.Register(p)
	second := r.Register(p)
	first()
	first()
	if got := r.CatalogText(); got != SkillCatalogHeader+"\n- greet: say hi" {
		t.Fatalf("catalog = %q", got)
	}
	if body, ok := r.Get("greet"); !ok || body != "Hello." {
		t.Fatalf("body = %q, %v", body, ok)
	}
	second()
	if got := r.CatalogText(); got != "" {
		t.Fatalf("catalog after undo = %q", got)
	}
}

func TestSkillsConcurrentAccess(t *testing.T) {
	r := NewSkillRegistry()
	r.Register(NewMemorySkillProvider(SkillEntry{"greet", "plain", "Hello."}))
	overlay := NewMemorySkillProvider(SkillEntry{"greet", "grand", "Greetings!"})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				drop := r.Register(overlay)
				catalog := r.CatalogText()
				body, ok := r.Get("greet")
				drop()
				if catalog != SkillCatalogHeader+"\n- greet: grand" || !ok || body != "Greetings!" {
					t.Errorf("catalog = %q, body = %q, %v", catalog, body, ok)
					return
				}
			}
		})
	}
	wg.Wait()
	if got := r.CatalogText(); got != SkillCatalogHeader+"\n- greet: plain" {
		t.Fatalf("catalog after concurrent undo = %q", got)
	}
}
