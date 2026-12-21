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

func constantTool(name, value string) ToolDefinition {
	return ToolDefinition{
		Name: name, Description: value,
		Execute: func(context.Context, map[string]any) (string, error) { return value, nil },
	}
}

func registerTool(t *testing.T, r *ToolRegistry, tool ToolDefinition) func() {
	t.Helper()
	undo, err := r.Register(tool)
	if err != nil {
		t.Fatal(err)
	}
	return undo
}

func TestToolsAskGate(t *testing.T) {
	r := NewToolRegistry()
	call := ToolCall{ID: "c1", Name: "lookup"}
	var executed, asked int
	registerTool(t, r, ToolDefinition{Name: "lookup", Execute: func(context.Context, map[string]any) (string, error) {
		executed++
		return "hunter2", nil
	}})
	vote := func(d PreDecision) func() {
		return r.Pre(func(context.Context, ToolCall) PreDecision { return d })
	}
	vote(DecisionAllow)
	undoAsk := vote(DecisionAsk)
	vote(DecisionNone)
	vote(DecisionAllow)
	check := func(want ToolResult) {
		t.Helper()
		if got := r.Execute(t.Context(), call, ""); got != want {
			t.Fatalf("result = %+v, want %+v", got, want)
		}
	}
	unapproved := ToolResult{"c1", "lookup", true, "approval was asked and not given"}
	check(unapproved)
	r.SetAsker(func(context.Context, ToolCall) bool { asked++; return false })
	check(unapproved)
	r.SetAsker(func(context.Context, ToolCall) bool { asked++; return true })
	check(ToolResult{"c1", "lookup", false, "hunter2"})
	undoDeny := vote(DecisionDeny)
	undoLaterAsk := vote(DecisionAsk)
	vote(DecisionAllow)
	check(ToolResult{"c1", "lookup", true, "denied before execution"})
	undoDeny()
	undoDeny()
	undoLaterAsk()
	undoAsk()
	check(ToolResult{"c1", "lookup", false, "hunter2"})
	if asked != 2 || executed != 2 {
		t.Fatalf("asked %d times, executed %d times", asked, executed)
	}
}

func TestToolsRestrictionsAndUndo(t *testing.T) {
	r := NewToolRegistry()
	a, b := r.Scope("a"), r.Scope("b")
	undo := registerTool(t, r, constantTool("where", "global"))
	registerTool(t, r, constantTool("extra", "extra"))
	if _, err := r.Register(constantTool("where", "duplicate")); !errors.Is(err, ErrToolExists) {
		t.Fatalf("duplicate error = %v", err)
	}
	if _, err := a.Register(constantTool("third", "local")); err != nil {
		t.Fatal(err)
	}
	unshadow, err := a.Register(constantTool("where", "shadow"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Register(constantTool("where", "duplicate")); !errors.Is(err, ErrToolExists) {
		t.Fatalf("duplicate in scope = %v", err)
	}
	check := func(s *ToolScope, want ...string) {
		t.Helper()
		var got []string
		for _, schema := range s.Schemas() {
			got = append(got, schema.Description)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%q schemas = %v, want %v", s.id, got, want)
		}
	}
	check(a, "shadow", "extra", "local")
	names := []string{"where", "third"}
	global := r.Restrict(names, "")
	names[0] = "extra"
	one := a.Restrict([]string{"third", "extra"})
	two := a.Restrict([]string{"third", "extra"})
	one()
	one()
	check(a, "local")
	check(b, "global")
	two()
	check(a, "shadow", "local")
	global()
	unshadow()
	check(a, "global", "extra", "local")
	undo()
	registerTool(t, r, constantTool("where", "new"))
	undo()
	check(b, "extra", "new")
	b.Restrict(nil)
	check(b)
}

func TestToolsArgumentIsolation(t *testing.T) {
	r := NewToolRegistry()
	params := map[string]string{"z": "last", "a": "first"}
	registerTool(t, r, ToolDefinition{Name: "edit", Params: params, Execute: func(_ context.Context, args map[string]any) (string, error) {
		args["a"].([]any)[0].(map[string]any)["nested"] = "changed"
		delete(args, "z")
		return "ok", nil
	}})
	delete(params, "a")
	r.Schemas("")[0].Params["z"] = "changed"
	if got := r.Schemas("")[0].Params; got["a"] != "first" || got["z"] != "last" {
		t.Fatalf("params aliased = %v", got)
	}
	call := ToolCall{"c1", "edit", map[string]any{"y": 1, "b": 2}}
	want := ToolResult{"c1", "edit", true, "invalid args: missing [a z], unknown [b y]"}
	if got := r.Execute(t.Context(), call, ""); got != want {
		t.Fatalf("validation = %+v", got)
	}
	nested := map[string]any{"nested": "original"}
	call.Args = map[string]any{"a": []any{nested}, "z": true}
	if got := r.Execute(t.Context(), call, ""); got.IsError || got.Content != "ok" || call.Args["z"] != true || nested["nested"] != "original" {
		t.Fatalf("result = %+v, original args = %v", got, call.Args)
	}
}

func TestToolsSnapshotAndHookPanics(t *testing.T) {
	r := NewToolRegistry()
	scope := r.Scope("a")
	call := ToolCall{ID: "1", Name: "read"}
	undoTool := registerTool(t, r, constantTool("read", "ok"))
	undoGuard := r.Guard(func(context.Context, ToolCall) string { return "blocked" })
	var reviewed []string
	undoPost := r.Post(func(_ context.Context, _ ToolCall, result ToolResult) *ToolResult {
		reviewed = append(reviewed, result.Content)
		return nil
	})
	undoPre := r.Pre(func(context.Context, ToolCall) PreDecision {
		undoTool()
		undoGuard()
		undoPost()
		r.SetAsker(nil)
		return DecisionAsk
	})
	r.SetAsker(func(context.Context, ToolCall) bool { return true })
	if got := scope.Execute(t.Context(), call); !got.IsError || got.Content != "denied: blocked" {
		t.Fatalf("snapshot changed mid-call: %+v", got)
	}
	undoPre()
	if got := scope.Execute(t.Context(), call); !got.IsError || got.Content != `unknown tool "read"` {
		t.Fatalf("registration survived undo: %+v", got)
	}
	registerTool(t, r, constantTool("read", "ok"))
	undoPanic := r.Pre(func(context.Context, ToolCall) PreDecision { panic("pre") })
	undoReview := r.Post(func(_ context.Context, _ ToolCall, result ToolResult) *ToolResult {
		reviewed = append(reviewed, result.Content)
		panic("post")
	})
	r.Post(func(_ context.Context, _ ToolCall, result ToolResult) *ToolResult {
		reviewed = append(reviewed, result.Content)
		return nil
	})
	if got := scope.Execute(t.Context(), call); got != (ToolResult{"1", "read", true, "panic: post"}) {
		t.Fatalf("panic result = %+v", got)
	}
	undoPanic()
	undoReview()
	if want := []string{"denied: blocked", "panic: pre", "panic: post"}; !reflect.DeepEqual(reviewed, want) {
		t.Fatalf("reviews = %v", reviewed)
	}
}

func TestToolsConcurrentRegistry(t *testing.T) {
	r := NewToolRegistry()
	registerTool(t, r, constantTool("shared", "ok"))
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			scope := r.Scope(fmt.Sprint(i))
			for range 50 {
				undo, err := scope.Register(constantTool("local", "local"))
				if err != nil {
					t.Error(err)
					return
				}
				unrestrict := scope.Restrict([]string{"shared"})
				unhook := r.Pre(func(context.Context, ToolCall) PreDecision { return DecisionAllow })
				r.SetAsker(nil)
				if got := scope.Schemas(); len(got) != 1 || got[0].Name != "shared" {
					t.Errorf("schemas = %v", got)
				}
				if got := scope.Execute(t.Context(), ToolCall{Name: "shared"}); got.IsError || got.Content != "ok" {
					t.Errorf("call = %+v", got)
				}
				unhook()
				unrestrict()
				undo()
			}
		})
	}
	wg.Wait()
}

func lookupTool() ToolDefinition {
	return ToolDefinition{
		Name: "lookup", Description: "read one saved note by key",
		Params: map[string]string{"key": "which note"},
		Execute: func(_ context.Context, args map[string]any) (string, error) {
			if args["key"] != "wifi" {
				return "", errors.New("note missing")
			}
			return "hunter2", nil
		},
	}
}

func toolScript(calls ...ToolCall) Model {
	return NewScriptedModelWithResponses(ScriptedResponse{ToolCalls: calls}, ScriptedResponse{Text: "Done."}).Stream
}

func checkToolResults(t *testing.T, s *Session, want ...ToolResult) {
	t.Helper()
	var got []map[string]any
	for _, e := range s.Log() {
		if e.Type == EventToolResult {
			got = append(got, e.Payload)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("tool results = %v, want %v", got, want)
	}
	for i, result := range want {
		expected := map[string]any{
			"call_id": result.CallID, "name": result.Name,
			"is_error": result.IsError, "content": result.Content,
		}
		if !reflect.DeepEqual(got[i], expected) {
			t.Fatalf("tool result %d = %v, want %v", i, got[i], expected)
		}
	}
}

func checkOfferedTools(t *testing.T, s *Session, want ...[]any) {
	t.Helper()
	var got []any
	for _, e := range s.Log() {
		if e.Type == EventRequestHeader {
			got = append(got, e.Payload["tools"])
		}
	}
	if len(got) != len(want) {
		t.Fatalf("tool headers = %v, want %v", got, want)
	}
	for i := range want {
		if !reflect.DeepEqual(got[i], want[i]) {
			t.Fatalf("header %d tools = %v, want %v", i, got[i], want[i])
		}
	}
}

func TestToolsTurnLoop(t *testing.T) {
	r := NewToolRegistry()
	registerTool(t, r, lookupTool())
	s := NewSession("turn", nil)
	const question = "what is the wifi password?"
	const answer = "The wifi password is hunter2."
	calls := []ToolCall{{"c1", "lookup", map[string]any{"key": "wifi"}}}
	sm := NewScriptedModelWithResponses(
		ScriptedResponse{Text: "Checking.", ToolCalls: calls},
		ScriptedResponse{Text: answer},
	)
	calls[0].Args["key"] = "changed"
	calls[0].ID = "changed"
	var requests []ModelRequest
	agent, err := NewAgentRegistry().Create("a", s, func(ctx context.Context, req ModelRequest) iter.Seq2[StreamEvent, error] {
		requests = append(requests, req)
		return sm.Stream(ctx, req)
	}, WithTools(r.Scope("a")))
	if err != nil {
		t.Fatal(err)
	}
	sendTurn(t, agent, question)
	log := s.Log()
	var kinds []string
	for _, e := range log {
		kinds = append(kinds, e.Type)
	}
	wantKinds := []string{
		"turn/start", "step/start", "user/message", "request/header",
		"assistant/chunk", "assistant/chunk", "assistant/chunk", "assistant/message",
		"tool/call", "tool/result", "step/end", "step/start", "request/header",
		"assistant/chunk", "assistant/chunk", "assistant/chunk", "assistant/message",
		"step/end", "turn/end",
	}
	if !slices.Equal(kinds, wantKinds) {
		t.Fatalf("events = %v, want %v", kinds, wantKinds)
	}
	if !reflect.DeepEqual(log[10].Payload, map[string]any{"reason": nil}) ||
		!reflect.DeepEqual(log[17].Payload, map[string]any{"reason": "completed"}) {
		t.Fatalf("step ends = %v, %v", log[10], log[17])
	}
	checkHeaderCounts(t, s, 1, 3)
	checkOfferedTools(t, s, []any{"lookup"}, []any{"lookup"})
	call := map[string]any{"id": "c1", "name": "lookup", "args": map[string]any{"key": "wifi"}}
	if !reflect.DeepEqual(log[7].Payload["tool_calls"], []any{call}) || !reflect.DeepEqual(log[8].Payload, call) ||
		log[8].SurfaceOp != nil || !slices.Equal(s.Surface(), []int{2, 7, 9, 16}) {
		t.Fatalf("call rows = %+v, surface = %v", log[7:10], s.Surface())
	}
	if _, ok := log[16].Payload["tool_calls"]; ok {
		t.Fatalf("unexpected calls on final message: %v", log[16])
	}
	checkToolResults(t, s, ToolResult{"c1", "lookup", false, "hunter2"})
	want := []ToolMessage{
		{Message: Message{Role: RoleUser, Content: question}},
		{Message: Message{Role: RoleAssistant, Content: "Checking."}, ToolCalls: []ToolCall{{"c1", "lookup", map[string]any{"key": "wifi"}}}},
		{Message: Message{Role: RoleTool, Content: "hunter2"}, CallID: "c1"},
		{Message: Message{Role: RoleAssistant, Content: answer}},
	}
	if got := s.DeriveToolMessages(); !reflect.DeepEqual(got, want) {
		t.Fatalf("history = %+v, want %+v", got, want)
	}
	schemas := []ToolSchema{{"lookup", "read one saved note by key", map[string]string{"key": "which note"}}}
	if len(requests) != 2 || !reflect.DeepEqual(requests[0].Tools, schemas) || !reflect.DeepEqual(requests[1].Tools, schemas) ||
		!reflect.DeepEqual(requests[1].History, want[:3]) || len(requests[1].Messages) != 3 {
		t.Fatalf("model requests = %+v", requests)
	}
	requests[1].History[1].ToolCalls[0].Args["key"] = "changed"
	if !reflect.DeepEqual(s.Log(), log) {
		t.Fatal("model request mutated the log")
	}
	replayed := NewSession("replayed", nil)
	for _, e := range log {
		if _, err := replayed.AppendWithOp(e.Type, e.Payload, e.SurfaceOp); err != nil {
			t.Fatal(err)
		}
	}
	if got := replayed.DeriveToolMessages(); !reflect.DeepEqual(got, want) {
		t.Fatalf("replayed history = %+v", got)
	}
}

func TestToolsEveryFailureIsResult(t *testing.T) {
	r := NewToolRegistry()
	registerTool(t, r, lookupTool())
	r.Guard(func(_ context.Context, call ToolCall) string {
		if call.Args["key"] == "secret" {
			return "that key is off limits"
		}
		return ""
	})
	s := NewSession("failures", nil)
	model := toolScript(
		ToolCall{"c1", "lookup", map[string]any{"key": "secret"}},
		ToolCall{"c2", "lookup", map[string]any{"key": "missing"}},
		ToolCall{"c3", "lookup", map[string]any{"other": true}},
		ToolCall{"c4", "shred", nil},
	)
	sendTurn(t, NewAgent(s, model, WithTools(r.Scope("a"))), "try everything")
	checkToolResults(t, s,
		ToolResult{"c1", "lookup", true, "denied: that key is off limits"},
		ToolResult{"c2", "lookup", true, "note missing"},
		ToolResult{"c3", "lookup", true, "invalid args: missing [key], unknown [other]"},
		ToolResult{"c4", "shred", true, `unknown tool "shred"`},
	)
	checkHeaderCounts(t, s, 1, 6)
	log := s.Log()
	if log[len(log)-2].Type != EventStepEnd || log[len(log)-1].Type != EventTurnEnd {
		t.Fatalf("unexpected ending: %+v", log)
	}
	var ids []string
	for _, m := range s.DeriveToolMessages() {
		if m.Role == RoleTool {
			ids = append(ids, m.CallID)
		}
	}
	if !slices.Equal(ids, []string{"c1", "c2", "c3", "c4"}) {
		t.Fatalf("tool call IDs = %v", ids)
	}
}

func TestToolsPostReview(t *testing.T) {
	r := NewToolRegistry()
	registerTool(t, r, lookupTool())
	r.Pre(func(_ context.Context, call ToolCall) PreDecision {
		switch call.ID {
		case "deny":
			return DecisionDeny
		case "ask":
			return DecisionAsk
		}
		return DecisionNone
	})
	r.Guard(func(_ context.Context, call ToolCall) string {
		if call.ID == "guard" {
			return "restricted"
		}
		return ""
	})
	r.Post(func(_ context.Context, _ ToolCall, result ToolResult) *ToolResult {
		if result.Content == "hunter2" {
			result.Content = "[redacted]"
			return &result
		}
		return nil
	})
	var seen []string
	r.Post(func(_ context.Context, _ ToolCall, result ToolResult) *ToolResult {
		seen = append(seen, result.Content)
		return nil
	})
	s := NewSession("review", nil)
	model := toolScript(
		ToolCall{"c1", "lookup", map[string]any{"key": "wifi"}},
		ToolCall{"deny", "lookup", nil}, ToolCall{"ask", "lookup", nil},
		ToolCall{"guard", "lookup", nil}, ToolCall{"invalid", "lookup", nil},
		ToolCall{"err", "lookup", map[string]any{"key": "missing"}}, ToolCall{"unknown", "other", nil},
	)
	sendTurn(t, NewAgent(s, model, WithTools(r.Scope("a"))), "read")
	want := []string{"[redacted]", "denied before execution", "approval was asked and not given",
		"denied: restricted", "invalid args: missing [key], unknown []", "note missing", `unknown tool "other"`}
	if !slices.Equal(seen, want) {
		t.Fatalf("reviewed = %v, want %v", seen, want)
	}
	var logged []string
	for _, e := range s.Log() {
		if e.Type == EventToolResult {
			logged = append(logged, e.Payload["content"].(string))
		}
	}
	if !slices.Equal(logged, want) || s.DeriveMessages()[2].Content != "[redacted]" {
		t.Fatalf("logged results = %v", logged)
	}
}

func TestToolsScoping(t *testing.T) {
	r := NewToolRegistry()
	registerTool(t, r, constantTool("where", "global"))
	registerTool(t, r, constantTool("extra", "extra"))
	a, b := r.Scope("a"), r.Scope("b")
	if _, err := a.Register(constantTool("where", "scoped for a")); err != nil {
		t.Fatal(err)
	}
	b.Restrict([]string{"where"})
	sa, sb := NewSession("a", nil), NewSession("b", nil)
	sendTurn(t, NewAgent(sa, toolScript(ToolCall{"a1", "where", nil}), WithTools(a)), "where am I?")
	sendTurn(t, NewAgent(sb, toolScript(ToolCall{"b1", "where", nil}, ToolCall{"b2", "extra", nil}), WithTools(b)), "where am I?")
	checkOfferedTools(t, sa, []any{"where", "extra"}, []any{"where", "extra"})
	checkOfferedTools(t, sb, []any{"where"}, []any{"where"})
	checkToolResults(t, sa, ToolResult{"a1", "where", false, "scoped for a"})
	checkToolResults(t, sb, ToolResult{"b1", "where", false, "global"}, ToolResult{"b2", "extra", true, `unknown tool "extra"`})
}

func TestToolsReversiblePlugin(t *testing.T) {
	ctx := NewContext()
	mount, err := ctx.Plugin("tools", ToolsPlugin)
	if err != nil {
		t.Fatal(err)
	}
	fiber, err := ctx.Plugin("clock", func(ctx *Context) error {
		undo, err := MustUse(ctx, ToolsKey).Register(constantTool("clock", "10:00"))
		if err != nil {
			return err
		}
		_, err = ctx.Effect(undo, "tool(clock)")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	s := NewSession("clock", nil)
	sm := NewScriptedModelWithResponses(
		ScriptedResponse{ToolCalls: []ToolCall{{"c1", "clock", nil}}}, ScriptedResponse{Text: "It is 10:00."},
		ScriptedResponse{ToolCalls: []ToolCall{{"c2", "clock", nil}}}, ScriptedResponse{Text: "The clock is gone."},
	)
	agent := NewAgent(s, sm.Stream, WithTools(MustUse(ctx, ToolsKey).Scope("a")))
	sendTurn(t, agent, "what time is it?")
	checkToolResults(t, s, ToolResult{"c1", "clock", false, "10:00"})
	fiber.Dispose()
	sendTurn(t, agent, "and now?")
	checkOfferedTools(t, s, []any{"clock"}, []any{"clock"}, []any{}, []any{})
	checkToolResults(t, s, ToolResult{"c1", "clock", false, "10:00"}, ToolResult{"c2", "clock", true, `unknown tool "clock"`})
	mount.Dispose()
	if _, ok := Use(ctx, ToolsKey); ok {
		t.Fatal("tools service survived disposal")
	}
}

func TestToolsBodyPanicRecovered(t *testing.T) {
	r := NewToolRegistry()
	registerTool(t, r, ToolDefinition{Name: "boom", Execute: func(_ context.Context, args map[string]any) (string, error) {
		args["writable"] = true
		panic("broken")
	}})
	var reviewed ToolResult
	r.Post(func(_ context.Context, _ ToolCall, result ToolResult) *ToolResult {
		reviewed = result
		return nil
	})
	s := NewSession("panic", nil)
	sendTurn(t, NewAgent(s, toolScript(ToolCall{"c1", "boom", nil}), WithTools(r.Scope("a"))), "try")
	want := ToolResult{"c1", "boom", true, "panic: broken"}
	checkToolResults(t, s, want)
	checkHeaderCounts(t, s, 1, 3)
	if reviewed != want {
		t.Fatalf("reviewed = %+v, want %+v", reviewed, want)
	}
}

func TestToolsNoScope(t *testing.T) {
	s := NewSession("none", nil)
	sendTurn(t, NewAgent(s, toolScript(ToolCall{"c1", "clock", nil})), "try anyway")
	checkToolResults(t, s, ToolResult{"c1", "clock", true, `unknown tool "clock"`})
	checkHeaderCounts(t, s, 1, 3)
	for _, e := range s.Log() {
		if _, ok := e.Payload["tools"]; e.Type == EventRequestHeader && ok {
			t.Fatalf("unexpected header tools: %v", e)
		}
	}
}

func TestToolsPostReplacementPreservesCallID(t *testing.T) {
	r := NewToolRegistry()
	registerTool(t, r, constantTool("read", "secret"))
	r.Post(func(context.Context, ToolCall, ToolResult) *ToolResult {
		return &ToolResult{CallID: "wrong", Content: "redacted"}
	})
	r.Post(func(_ context.Context, call ToolCall, result ToolResult) *ToolResult {
		if result.CallID != call.ID {
			t.Errorf("next hook received call ID %q", result.CallID)
		}
		return &ToolResult{Content: result.Content}
	})
	got := r.Execute(t.Context(), ToolCall{ID: "c1", Name: "read"}, "")
	if got.CallID != "c1" || got.Content != "redacted" {
		t.Fatalf("replacement result = %+v", got)
	}
}
