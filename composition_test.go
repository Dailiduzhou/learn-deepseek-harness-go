package harness

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestCompositionLayersStackOverEmptyList(t *testing.T) {
	empty, err := ApplyLayers()
	if err != nil || len(empty) != 0 {
		t.Fatalf("no layers = %v, %v", empty, err)
	}
	base := []EntryPatch{
		{ID: "a", Name: "first", Config: map[string]any{"v": 1}},
		{ID: "b", Name: "second"},
	}
	profile := []EntryPatch{
		{ID: "c", Name: "third", Config: map[string]any{"v": 3}},
		{ID: "a", Name: "ignored", Config: map[string]any{"v": 2}},
		{ID: "b", Disabled: true},
		{ID: "absent", Disabled: true},
	}
	rows, err := ApplyLayers(base, profile)
	if err != nil {
		t.Fatal(err)
	}
	want := []EntryRow{
		{ID: "a", Name: "first", Config: map[string]any{"v": 2}},
		{ID: "c", Name: "third", Config: map[string]any{"v": 3}},
	}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("rows = %+v, want %+v", rows, want)
	}
	rows, err = ApplyLayers(base, []EntryPatch{{ID: "ghost"}})
	if rows != nil || !errors.Is(err, ErrUnknownPatchID) || !strings.Contains(err.Error(), `"ghost"`) {
		t.Fatalf("unnamed insertion = %v, %v", rows, err)
	}
}

func TestCompositionPatchReplacesWholeConfig(t *testing.T) {
	base := []EntryPatch{{ID: "a", Name: "p", Config: map[string]any{"keep": 1, "drop": 2}}}
	profile := []EntryPatch{{ID: "a", Config: map[string]any{"keep": 9}}}
	rows, err := ApplyLayers(base, profile)
	if err != nil {
		t.Fatal(err)
	}
	profile[0].Config["keep"] = 10
	if !reflect.DeepEqual(rows[0].Config, map[string]any{"keep": 9}) {
		t.Fatalf("replacement config = %v", rows[0].Config)
	}
	rows, err = ApplyLayers(base, []EntryPatch{{ID: "a"}, {ID: "b", Name: "p"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if row.Config == nil || len(row.Config) != 0 {
			t.Fatalf("expected empty config for %q, got %#v", row.ID, row.Config)
		}
	}
}

func compositionProfile(responses any) []EntryPatch {
	return []EntryPatch{{ID: "model", Config: map[string]any{"name": "scripted", "responses": responses}}}
}

func checkCompositionReply(t *testing.T, session *Session, want string) {
	t.Helper()
	events := promptEventTypes(session)
	if len(events) < 3 || !slices.Equal(events[len(events)-3:], []string{"assistant/message", "step/end", "turn/end"}) {
		t.Fatalf("unexpected turn ending: %v", events)
	}
	reply, _ := session.Event(len(events) - 3)
	if got := reply.Payload["content"]; got != want {
		t.Fatalf("final reply = %q, want %q", got, want)
	}
}

func TestCompositionHarnessRuns(t *testing.T) {
	call := ToolCall{ID: "c1", Name: "shell", Args: map[string]any{"command": "echo composed from rows"}}
	profile := compositionProfile([]ScriptedResponse{
		{ToolCalls: []ToolCall{call}},
		{Text: "the rows are alive"},
	})
	ctx, fibers, err := Boot(MiniBase(), profile)
	if err != nil {
		t.Fatal(err)
	}
	if len(fibers) != 16 {
		t.Fatalf("mounted %d rows, want 16", len(fibers))
	}
	agent := MustUse(ctx, PrimaryAgentKey)
	if owner := MustUse(ctx, OwnerKey); owner.ID != "a1" || owner.Agent != agent || agent.Session().ID() != "s1" {
		t.Fatalf("owner = %+v, session = %q", owner, agent.Session().ID())
	}
	sendTurn(t, agent, "run a command")
	checkPromptLog(t, agent.Session(), []string{DefaultIdentity, DefaultIdentity}, nil)
	offered := []any{"skill", "read", "write", "shell", "shell_job", "job_output", "job_kill", "job_list", "subagent"}
	checkOfferedTools(t, agent.Session(), offered, offered)
	checkToolResults(t, agent.Session(), ToolResult{
		CallID: "c1", Name: "shell", Content: "mini-sandbox --policy echo-only -- echo composed from rows",
	})
	checkCompositionReply(t, agent.Session(), "the rows are alive")
}

func TestCompositionRowOrderCarriesNoLoadSemantics(t *testing.T) {
	scrambled := MiniBase()
	slices.Reverse(scrambled)
	ctx, _, err := Boot(scrambled, compositionProfile([]string{"order never mattered"}))
	if err != nil {
		t.Fatal(err)
	}
	agent := MustUse(ctx, PrimaryAgentKey)
	sendTurn(t, agent, "hello")
	checkCompositionReply(t, agent.Session(), "order never mattered")
}

func TestCompositionDisableIsLayerVerb(t *testing.T) {
	profile := compositionProfile([]ScriptedResponse{
		{ToolCalls: []ToolCall{skillCall("c1", "greet")}},
		{Text: "done"},
	})
	for _, tc := range []struct {
		name  string
		layer []EntryPatch
		want  string
	}{
		{"enabled", nil, `unknown skill "greet"`},
		{"disabled", []EntryPatch{{ID: "skills", Disabled: true}}, `unknown tool "skill"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, _, err := Boot(MiniBase(), profile, tc.layer)
			if err != nil {
				t.Fatal(err)
			}
			agent := MustUse(ctx, PrimaryAgentKey)
			sendTurn(t, agent, "load greet")
			checkToolResults(t, agent.Session(), ToolResult{CallID: "c1", Name: "skill", IsError: true, Content: tc.want})
		})
	}
}

func TestCompositionAuditNamesWhatStillWaits(t *testing.T) {
	rows, err := ApplyLayers(MiniBase(), []EntryPatch{{ID: "sessions", Disabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := NewContext()
	_, err = MountEntries(ctx, rows, nil)
	if !errors.Is(err, ErrRowsNeverActivated) {
		t.Fatalf("missing sessions: %v", err)
	}
	for _, want := range []string{"'agent' waits on sessions", "'job-tools' waits on owner", "'subagent-tools' waits on owner"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("audit %q missing %q", err, want)
		}
	}
	if _, ok := Use(ctx, ToolsKey); ok {
		t.Fatal("failed mount left tools installed")
	}
}

func TestCompositionTypedRequirementsAndRounds(t *testing.T) {
	ctx := NewContext()
	number := NewServiceKey[int]("value")
	text := NewServiceKey[string]("value")
	if _, err := Provide(ctx, text, "already here"); err != nil {
		t.Fatal(err)
	}
	var order []string
	record := func(ctx *Context) error {
		order = append(order, ctx.Fiber().Label())
		return nil
	}
	plugins := map[string]PluginFactory{
		"provide": fixedPlugin(ProvidePlugin(number, 42)),
		"both":    fixedPlugin(record, RequireService(number), RequireService(text)),
		"text":    fixedPlugin(record, RequireService(text)),
	}
	rows := []EntryRow{
		{ID: "provider", Name: "provide"},
		{ID: "next", Name: "both"},
		{ID: "now", Name: "text"},
	}
	before := slices.Clone(rows)
	if _, err := MountEntries(ctx, rows, plugins); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(order, []string{"now", "next"}) || !reflect.DeepEqual(rows, before) {
		t.Fatalf("activation order = %q, input rows = %+v", order, rows)
	}
}

func TestCompositionMountFailuresPreserveExistingServices(t *testing.T) {
	ctx := NewContext()
	llm := NewLLMRuntime()
	if _, err := Provide(ctx, LLMKey, llm); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name      string
		responses any
		want      string
	}{
		{"build", 42, "responses"},
		{"duplicate adapter", []string{"unused"}, ErrLLMAdapterExists.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := []EntryRow{
				{ID: "first", Name: "scripted-llm", Config: map[string]any{"name": "test", "responses": nil}},
				{ID: "second", Name: "scripted-llm", Config: map[string]any{"name": "test", "responses": tc.responses}},
			}
			fibers, err := MountEntries(ctx, rows, nil)
			if err == nil || !strings.Contains(err.Error(), tc.want) || fibers != nil {
				t.Fatalf("mount returned %v, %v, want error containing %q", fibers, err, tc.want)
			}
			if MustUse(ctx, LLMKey) != llm {
				t.Fatal("mount replaced existing LLM runtime")
			}
			if _, _, err := DrainStream(llm.Model("test")(t.Context(), ModelRequest{})); !errors.Is(err, ErrLLMAdapterNotFound) {
				t.Fatalf("first adapter after rollback: %v", err)
			}
		})
	}
}

func TestCompositionUnknownPluginAndReversibleFibers(t *testing.T) {
	built := false
	plugins := map[string]PluginFactory{
		"first": {Build: func(map[string]any) (func(*Context) error, error) {
			built = true
			return ToolsPlugin, nil
		}},
	}
	rows := []EntryRow{{ID: "a", Name: "first"}, {ID: "b", Name: "bogus"}}
	_, err := MountEntries(NewContext(), rows, plugins)
	if built || !errors.Is(err, ErrUnknownPlugin) || !strings.Contains(err.Error(), `"bogus"`) {
		t.Fatalf("plugin validation: built = %v, err = %v", built, err)
	}

	ctx, fibers, err := Boot(MiniBase())
	if err != nil {
		t.Fatal(err)
	}
	tools := MustUse(ctx, ToolsKey).Scope("a1")
	if _, ok := Use(ctx, SkillsKey); !ok || !tools.IsSafe(skillCall("1", "greet")) {
		t.Fatal("skills service or tool missing before disposal")
	}
	fibers["skills"].Dispose()
	if _, ok := Use(ctx, SkillsKey); ok {
		t.Fatal("skills service survived disposal")
	}
	if got := tools.Execute(t.Context(), skillCall("2", "greet")); !got.IsError || got.Content != `unknown tool "skill"` {
		t.Fatalf("skill after disposal = %+v", got)
	}
	model := MustUse(ctx, LLMKey).Model("scripted")
	if _, _, err := DrainStream(model(t.Context(), ModelRequest{})); !errors.Is(err, ErrNoScriptedResponse) {
		t.Fatalf("empty script: %v", err)
	}
	fibers["model"].Dispose()
	if _, _, err := DrainStream(model(t.Context(), ModelRequest{})); !errors.Is(err, ErrLLMAdapterNotFound) {
		t.Fatalf("disposed adapter: %v", err)
	}
	fibers["agent"].Dispose()
	if _, ok := Use(ctx, PrimaryAgentKey); ok {
		t.Fatal("primary agent survived disposal")
	}
	if _, ok := Use(ctx, OwnerKey); ok {
		t.Fatal("owner survived disposal")
	}
}

func TestCompositionRejectsDuplicateIDsBeforeBuilding(t *testing.T) {
	plugins := map[string]PluginFactory{
		"test": {Build: func(map[string]any) (func(*Context) error, error) {
			t.Fatal("built a plugin before validating entry IDs")
			return nil, nil
		}},
	}
	rows := []EntryRow{{ID: "dup", Name: "test"}, {ID: "dup", Name: "test"}}
	fibers, err := MountEntries(NewContext(), rows, plugins)
	if fibers != nil || !errors.Is(err, ErrDuplicateEntryID) || !strings.Contains(err.Error(), `"dup"`) {
		t.Fatalf("duplicate IDs returned %v, %v", fibers, err)
	}
}

func TestCompositionRejectsEmptyAgentConfig(t *testing.T) {
	for _, key := range []string{"agent", "session", "model"} {
		cfg := map[string]any{"agent": "a", "session": "s", "model": "m"}
		cfg[key] = ""
		if _, err := buildPrimaryAgent(cfg); err == nil {
			t.Errorf("accepted empty %s", key)
		}
	}
}
