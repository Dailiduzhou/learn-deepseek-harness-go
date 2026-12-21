package harness

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"reflect"
	"slices"
	"sync"
	"testing"
)

func mountPrompt(t *testing.T) (*SystemPrompt, *Context, *Fiber) {
	t.Helper()
	ctx := NewContext()
	fiber, err := ctx.Plugin("prompt", SystemPromptPlugin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fiber.Dispose)
	return MustUse(ctx, SystemPromptKey), ctx, fiber
}

func promptEventTypes(s *Session) []string {
	var types []string
	for _, e := range s.Log() {
		types = append(types, e.Type)
	}
	return types
}

func checkPromptLog(t *testing.T, s *Session, systems, snapshots []string) {
	t.Helper()
	var headers, rows []string
	for _, e := range s.Log() {
		switch {
		case e.Type == EventRequestHeader:
			headers = append(headers, e.Payload["system"].(string))
		case IsSnapshot(e):
			rows = append(rows, e.Payload["content"].(string))
		}
	}
	if !slices.Equal(headers, systems) || !slices.Equal(rows, snapshots) {
		t.Fatalf("systems = %q, snapshots = %q, want %q and %q", headers, rows, systems, snapshots)
	}
	latest, ok := LatestSnapshot(s)
	if ok != (len(snapshots) > 0) || (ok && latest != snapshots[len(snapshots)-1]) {
		t.Fatalf("LatestSnapshot = %q, %v", latest, ok)
	}
}

func TestSystemPromptThreeArtifacts(t *testing.T) {
	p, _, _ := mountPrompt(t)
	if _, err := p.Variable("user", "Ada"); err != nil {
		t.Fatal(err)
	}
	p.Section("persona", "Answer {{user}} briefly.", 0)
	p.Section("guidance", "Prefer one sentence.", 0)
	p.Context("cwd", func(AssembleContext) string { return "cwd: /home/ada" }, 10)
	p.Context("time", func(AssembleContext) string { return "time: 10:00" }, 0)
	r := NewToolRegistry()
	registerTool(t, r, lookupTool())
	scope := r.Scope("main")
	s := NewSession("main", nil)
	var req ModelRequest
	model := func(ctx context.Context, request ModelRequest) iter.Seq2[StreamEvent, error] {
		req = request
		return NewScriptedModel("Hello.").Stream(ctx, request)
	}
	sendTurn(t, NewAgent(s, model, WithTools(scope), WithSystemPrompt(p)), "hi")

	const system = DefaultIdentity + "\n\nAnswer Ada briefly.\n\nPrefer one sentence."
	const snapshot = "time: 10:00\ncwd: /home/ada"
	checkPromptLog(t, s, []string{system}, []string{snapshot})
	checkHeaderCounts(t, s, 2)
	checkOfferedTools(t, s, []any{"lookup"})
	prefix := []string{"turn/start", "step/start", "user/message", "user/message", "request/header"}
	if got := promptEventTypes(s); len(got) < len(prefix) || !slices.Equal(got[:len(prefix)], prefix) {
		t.Fatalf("events = %v", got)
	}
	want := []Message{{RoleUser, "hi"}, {RoleUser, snapshot}}
	if req.System != system || !reflect.DeepEqual(req.Tools, scope.Schemas()) ||
		!slices.Equal(req.Messages, want) || !slices.Equal(textMessages(req.History), want) {
		t.Fatalf("request = %+v", req)
	}
	if got := s.DeriveMessages(); !slices.Equal(got, append(want, Message{RoleAssistant, "Hello."})) {
		t.Fatalf("messages = %+v", got)
	}
}

func TestSystemPromptStableSystemSnapshotReemit(t *testing.T) {
	p, _, _ := mountPrompt(t)
	clock := "10:00"
	p.Context("time", func(AssembleContext) string { return "time: " + clock }, 0)
	r := NewToolRegistry()
	registerTool(t, r, ToolDefinition{Name: "tick", Execute: func(context.Context, map[string]any) (string, error) {
		clock = "10:01"
		return clock, nil
	}})
	s := NewSession("clock", nil)
	model := toolScript(ToolCall{ID: "1", Name: "tick"})
	sendTurn(t, NewAgent(s, model, WithTools(r.Scope("")), WithSystemPrompt(p)), "tick")
	checkPromptLog(t, s, []string{DefaultIdentity, DefaultIdentity}, []string{"time: 10:00", "time: 10:01"})
	checkHeaderCounts(t, s, 2, 5)
	types := promptEventTypes(s)
	i := 2 + slices.Index(types[2:], EventStepStart)
	if i < 2 || i+3 > len(types) || !slices.Equal(types[i:i+3], []string{"step/start", "user/message", "request/header"}) {
		t.Fatalf("events = %v", types)
	}
}

func TestSystemPromptSnapshotDedupe(t *testing.T) {
	p, _, _ := mountPrompt(t)
	p.Context("cwd", func(AssembleContext) string { return "cwd: /home/ada" }, 0)
	r := NewToolRegistry()
	registerTool(t, r, constantTool("ping", "pong"))
	s := NewSession("cwd", nil)
	a := NewAgent(s, toolScript(ToolCall{ID: "1", Name: "ping"}), WithTools(r.Scope("")), WithSystemPrompt(p))
	sendTurn(t, a, "ping")
	a.SetModel(NewScriptedModel("OK").Stream)
	sendTurn(t, a, "again")
	checkHeaderCounts(t, s, 2, 4, 6)
	checkPromptLog(t, s, []string{DefaultIdentity, DefaultIdentity, DefaultIdentity}, []string{"cwd: /home/ada"})
}

func TestSystemPromptStrictInterpolation(t *testing.T) {
	for _, name := range []string{"missing", "user"} {
		t.Run(name, func(t *testing.T) {
			p, _, _ := mountPrompt(t)
			if _, err := p.Variable("user", nil); err != nil {
				t.Fatal(err)
			}
			if undo, err := p.Variable("user", "Ada"); undo != nil || !errors.Is(err, ErrPromptVariableExists) {
				t.Fatalf("duplicate variable error = %v", err)
			}
			p.Section("bad", "{{"+name+"}}", 0)
			p.Context("cwd", func(AssembleContext) string { return "cwd" }, 0)
			s := NewSession("error", nil)
			model := func(context.Context, ModelRequest) iter.Seq2[StreamEvent, error] {
				t.Fatal("model called after interpolation failure")
				return nil
			}
			a := NewAgent(s, model, WithSystemPrompt(p))
			err := a.Send(t.Context(), "hi")
			if !errors.Is(err, ErrPromptVariableUnset) || err.Error() != fmt.Sprintf("%s: %q", ErrPromptVariableUnset, name) {
				t.Fatalf("interpolation error = %v", err)
			}
			if got := promptEventTypes(s); a.Status() != AgentStatusIdle || !slices.Equal(got, []string{"turn/start", "step/start", "user/message"}) {
				t.Fatalf("status = %s, events = %v", a.Status(), got)
			}
		})
	}
}

func TestSystemPromptReversible(t *testing.T) {
	p, ctx, fiber := mountPrompt(t)
	dropSection := p.Section("style", "Be verbose.", 0)
	dropContext := p.Context("time", func(AssembleContext) string { return "time: 10:00" }, 0)
	s := NewSession("undo", nil)
	a := NewAgent(s, NewScriptedModel("one", "two").Stream, WithSystemPrompt(p))
	sendTurn(t, a, "first")
	for range 2 {
		dropSection()
		dropContext()
	}
	sendTurn(t, a, "second")
	checkPromptLog(t, s, []string{DefaultIdentity + "\n\nBe verbose.", DefaultIdentity}, []string{"time: 10:00"})
	if got, err := p.Assemble(AssembleContext{}); err != nil || got.RuntimeContext != "" {
		t.Fatalf("after undo = %+v, %v", got, err)
	}
	fiber.Dispose()
	if _, ok := Use(ctx, SystemPromptKey); ok {
		t.Fatal("service survived unmount")
	}
	r := NewToolRegistry()
	registerTool(t, r, lookupTool())
	if got, err := p.Assemble(AssembleContext{Tools: r.Scope("")}); err != nil || !reflect.DeepEqual(got, PromptAssembly{}) {
		t.Fatalf("after unmount = %+v, %v", got, err)
	}
}

func TestSystemPromptProviderSnapshot(t *testing.T) {
	p := NewSystemPrompt()
	drop, err := p.Variable("n", 42)
	if err != nil {
		t.Fatal(err)
	}
	schemas := []ToolSchema{{Name: "first", Params: map[string]string{"key": "value"}}}
	remove := p.Tools(func(AssembleContext) []ToolSchema { return schemas })
	p.Tools(func(AssembleContext) []ToolSchema { return []ToolSchema{{Name: "second"}} })
	p.Section("empty", "", -1)
	p.Context("empty", func(AssembleContext) string { return "" }, 0)
	p.Context("literal", func(AssembleContext) string { return "{{n}}" }, 0)
	var once sync.Once
	p.SectionFunc("dynamic", func(AssembleContext) string {
		once.Do(func() {
			drop()
			if _, err := p.Variable("n", 43); err != nil {
				t.Fatal(err)
			}
			drop()
			remove()
			remove()
			p.Context("later", func(AssembleContext) string { return "later" }, 0)
		})
		return "number {{n}}"
	}, 0)
	first, err := p.Assemble(AssembleContext{})
	if err != nil || first.System != "number 42" || first.RuntimeContext != "{{n}}" ||
		len(first.Tools) != 2 || first.Tools[0].Name != "first" || first.Tools[1].Name != "second" {
		t.Fatalf("first assembly = %+v, %v", first, err)
	}
	first.Tools[0].Name = "changed"
	first.Tools[0].Params["key"] = "changed"
	if schemas[0].Name != "first" || schemas[0].Params["key"] != "value" {
		t.Fatal("assembly aliases provider schemas")
	}
	second, err := p.Assemble(AssembleContext{})
	if err != nil || second.System != "number 43" || second.RuntimeContext != "{{n}}\nlater" ||
		len(second.Tools) != 1 || second.Tools[0].Name != "second" {
		t.Fatalf("second assembly = %+v, %v", second, err)
	}
}

func TestSystemPromptConcurrentRegistration(t *testing.T) {
	p := NewSystemPrompt()
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			name := fmt.Sprintf("v%d", i)
			for range 50 {
				drop, err := p.Variable(name, i)
				if err != nil {
					t.Error(err)
					return
				}
				section := p.Section(name, "{{"+name+"}}", 0)
				state := p.Context(name, func(AssembleContext) string { return name }, 0)
				tools := p.Tools(func(AssembleContext) []ToolSchema { return []ToolSchema{{Name: name}} })
				got, err := p.Assemble(AssembleContext{})
				if err != nil || got.System == "" || got.RuntimeContext == "" || len(got.Tools) == 0 {
					t.Errorf("assembly = %+v, %v", got, err)
					return
				}
				tools()
				state()
				section()
				drop()
			}
		})
	}
	wg.Wait()
	if got, err := p.Assemble(AssembleContext{}); err != nil || !reflect.DeepEqual(got, PromptAssembly{}) {
		t.Fatalf("after concurrent removal = %+v, %v", got, err)
	}
}

func TestSystemPromptUnicodeVariables(t *testing.T) {
	p := NewSystemPrompt()
	p.Section("greeting", "你好，{{用户名}}！编号 {{编号_２}}", 0)
	for _, v := range []struct{ name, value string }{{"用户名", "小明"}, {"编号_２", "42"}} {
		if _, err := p.Assemble(AssembleContext{}); !errors.Is(err, ErrPromptVariableUnset) {
			t.Fatalf("missing %q: %v", v.name, err)
		}
		if _, err := p.Variable(v.name, v.value); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := p.Assemble(AssembleContext{}); err != nil || got.System != "你好，小明！编号 42" {
		t.Fatalf("assembly = %+v, %v", got, err)
	}
}
