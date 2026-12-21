package harness

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
)

func subagentCall(id, provider, task, mode string) ToolCall {
	return ToolCall{id, "subagent", map[string]any{"provider": provider, "task": task, "mode": mode}}
}

func setupSubagents(t *testing.T, withJobs bool, factory func() Model, responses ...ScriptedResponse) (*Context, *Agent) {
	t.Helper()
	prompt, ctx, _ := mountPrompt(t)
	mountCapability(t, ctx, "sessions", SessionLogPlugin)
	mountCapability(t, ctx, "agents", AgentLoopPlugin)
	mountCapability(t, ctx, "tools", ToolsPlugin)
	mountCapability(t, ctx, "subagents", SubagentPlugin)
	session, err := MustUse(ctx, SessionsKey).Create("s1")
	if err != nil {
		t.Fatal(err)
	}
	parent, err := MustUse(ctx, AgentsKey).Create("a1", session, NewScriptedModelWithResponses(responses...).Stream,
		WithTools(MustUse(ctx, ToolsKey).Scope("a1")), WithSystemPrompt(prompt))
	if err != nil {
		t.Fatal(err)
	}
	owner := JobOwner{ID: "a1", Agent: parent}
	if withJobs {
		mountCapability(t, ctx, "jobs", JobsPlugin)
		mountCapability(t, ctx, "job tools", JobToolsPlugin(owner))
	}
	mountCapability(t, ctx, "subagent tool", SubagentToolsPlugin(owner))
	if factory != nil {
		undo, err := MustUse(ctx, SubagentsKey).Register("worker", InProcessSubagentProvider(ctx, factory))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(undo)
	}
	return ctx, parent
}

func TestSubagentForegroundAnswersWithChildsReply(t *testing.T) {
	const task, answer = "summarize the log", "the log has 12 rows"
	ctx, parent := setupSubagents(t, true, func() Model { return NewScriptedModel(answer).Stream },
		jobCalls(subagentCall("c1", "worker", task, "foreground")), ScriptedResponse{Text: "the worker is done"})
	undo, err := MustUse(ctx, ToolsKey).Scope("sub-1").Register(constantTool("read_log", "12 rows"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(undo)
	const prompt = "have the worker summarize the log"
	sendTurn(t, parent, prompt)
	checkInboxTurns(t, parent.Session(), inboxTurn{[]string{prompt}, []any{nil, "completed"}})
	checkToolResults(t, parent.Session(), ToolResult{"c1", "subagent", false, answer})

	child, ok := MustUse(ctx, SessionsKey).Get("sub-1")
	if !ok {
		t.Fatal("missing child session")
	}
	checkInboxTurns(t, child, inboxTurn{[]string{task}, []any{"completed"}})
	if got := child.DeriveMessages(); !slices.Equal(got, []Message{{RoleUser, task}, {RoleAssistant, answer}}) {
		t.Fatalf("child history = %+v", got)
	}
	checkPromptLog(t, child, []string{DefaultIdentity}, nil)
	checkOfferedTools(t, child, []any{"read_log"})
}

func shoutingProvider(req SubagentRequest) (SubagentRun, error) {
	return SubagentRun{
		Cancel:     func() {},
		Done:       func() (JobStatus, string) { return JobStatusCompleted, "" },
		ReadOutput: func() string { return strings.ToUpper(req.Task) },
	}, nil
}

func TestSubagentContractIsRunNotRunner(t *testing.T) {
	ctx, parent := setupSubagents(t, true, func() Model { return NewScriptedModel("the sum is 7").Stream },
		jobCalls(subagentCall("c1", "worker", "add the numbers", "foreground"),
			subagentCall("c2", "shouter", "add the numbers", "foreground")),
		ScriptedResponse{Text: "both answered"})
	if _, err := MustUse(ctx, SubagentsKey).Register("shouter", shoutingProvider); err != nil {
		t.Fatal(err)
	}
	sendTurn(t, parent, "ask both of them")
	checkToolResults(t, parent.Session(), ToolResult{"c1", "subagent", false, "the sum is 7"},
		ToolResult{"c2", "subagent", false, "ADD THE NUMBERS"})
	sessions := MustUse(ctx, SessionsKey)
	if _, ok := sessions.Get("sub-1"); !ok || len(sessions.sessions) != 2 {
		t.Fatalf("expected only s1 and sub-1, got %v", sessions.sessions)
	}
}

func checkSubagentFailure(t *testing.T, parent *Agent, want string) {
	t.Helper()
	checkToolResults(t, parent.Session(), ToolResult{"c1", "subagent", true, want})
	events := promptEventTypes(parent.Session())
	if len(events) < 3 || !slices.Equal(events[len(events)-3:], []string{EventAssistantMessage, EventStepEnd, EventTurnEnd}) {
		t.Fatalf("parent turn did not close normally: %v", events)
	}
}

func TestSubagentUnknownProviderIsNormalError(t *testing.T) {
	_, parent := setupSubagents(t, true, nil,
		jobCalls(subagentCall("c1", "nobody", "do a thing", "foreground")), ScriptedResponse{Text: "nobody was home"})
	sendTurn(t, parent, "delegate to a name that does not exist")
	checkSubagentFailure(t, parent, `no subagent provider registered: "nobody"`)
}

// gateModel keeps the child inside its stream until released or canceled.
func gateModel(gate <-chan struct{}, answer string) Model {
	return func(ctx context.Context, req ModelRequest) iter.Seq2[StreamEvent, error] {
		return func(yield func(StreamEvent, error) bool) {
			select {
			case <-gate:
				NewScriptedModel(answer).Stream(ctx, req)(yield)
			case <-ctx.Done():
				yield(StreamEvent{}, ctx.Err())
			}
		}
	}
}

func TestSubagentBackgroundDelegationIsAJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		open := sync.OnceFunc(func() { close(gate) })
		defer open()
		ctx, parent := setupSubagents(t, true, func() Model { return gateModel(gate, "overnight answer") },
			jobCalls(subagentCall("c1", "worker", "crunch the numbers", "background")),
			ScriptedResponse{Text: "started it"},
			jobCalls(jobControl("c2", "job_output", "job-1"), ToolCall{ID: "c3", Name: "job_list"}),
			ScriptedResponse{Text: "all done"})
		const prompt = "crunch the numbers in the background"
		sendTurn(t, parent, prompt)
		synctest.Wait()
		first := inboxTurn{[]string{prompt}, []any{nil, "completed"}}
		started := ToolResult{"c1", "subagent", false, "started job-1"}
		checkInboxTurns(t, parent.Session(), first)
		checkToolResults(t, parent.Session(), started)
		child, ok := MustUse(ctx, AgentsKey).Get("sub-1")
		if !ok || child.Status() != AgentStatusRunning {
			t.Fatal("child should still be waiting on the gate")
		}
		if snap, err := MustUse(ctx, JobsKey).Output("job-1", "a1"); err != nil || snap != (JobOutputSnapshot{Status: JobStatusRunning}) {
			t.Fatalf("output before release = %+v, %v", snap, err)
		}

		open()
		synctest.Wait()
		if parent.Status() != AgentStatusIdle || child.Status() != AgentStatusIdle {
			t.Fatal("agents did not settle after wakeup")
		}
		const notice = "job job-1 (worker: crunch the numbers) finished: completed"
		checkInboxTurns(t, parent.Session(), first, inboxTurn{[]string{notice}, []any{nil, "completed"}})
		checkToolResults(t, parent.Session(), started,
			ToolResult{"c2", "job_output", false, "completed; output: overnight answer"},
			ToolResult{"c3", "job_list", false, "job-1 [subagent] worker: crunch the numbers: completed"})
	})
}

func TestSubagentBackgroundWithoutJobsRefusesLoudly(t *testing.T) {
	ctx, parent := setupSubagents(t, false, func() Model { return NewScriptedModel("never used").Stream },
		jobCalls(subagentCall("c1", "worker", "crunch", "background")), ScriptedResponse{Text: "cannot background here"})
	sendTurn(t, parent, "run it in the background")
	checkSubagentFailure(t, parent, "no jobs registry mounted; use mode 'foreground'")
	if sessions := MustUse(ctx, SessionsKey); len(sessions.sessions) != 1 {
		t.Fatalf("unexpected child session: %v", sessions.sessions)
	}
}

func TestSubagentCrashedChildIsNormalError(t *testing.T) {
	for _, tc := range []struct {
		name, detail string
	}{
		{"error", "the child exploded"},
		{"panic", "panic: the child exploded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			explode := func(context.Context, ModelRequest) iter.Seq2[StreamEvent, error] {
				return func(yield func(StreamEvent, error) bool) {
					if tc.name == "panic" {
						panic("the child exploded")
					}
					yield(StreamEvent{}, errors.New("the child exploded"))
				}
			}
			_, parent := setupSubagents(t, true, func() Model { return explode },
				jobCalls(subagentCall("c1", "worker", "try anyway", "foreground")), ScriptedResponse{Text: "that went badly"})
			sendTurn(t, parent, "delegate to the doomed one")
			checkSubagentFailure(t, parent, "the subagent failed: "+tc.detail)
		})
	}
}

func TestSubagentReversibleAndDuplicateProvider(t *testing.T) {
	ctx := NewContext()
	mountCapability(t, ctx, "tools", ToolsPlugin)
	tool := mountCapability(t, ctx, "subagent tool", SubagentToolsPlugin(JobOwner{ID: "a1"}))
	tools := MustUse(ctx, ToolsKey)
	scope := tools.Scope("a1")
	call := subagentCall("c1", "shouter", "hello", "foreground")
	if got := scope.Execute(t.Context(), call); !got.IsError || !strings.Contains(got.Content, "subagents") {
		t.Fatalf("missing runtime: %+v", got)
	}
	service := mountCapability(t, ctx, "subagents", SubagentPlugin)
	r := MustUse(ctx, SubagentsKey)
	undo, err := r.Register("shouter", shoutingProvider)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Register("shouter", shoutingProvider); !errors.Is(err, ErrSubagentProviderExists) {
		t.Fatalf("duplicate registration: %v", err)
	}
	undo()
	if _, err := r.Start("shouter", "hello"); !errors.Is(err, ErrSubagentProviderNotFound) {
		t.Fatalf("start after undo: %v", err)
	}
	if _, err := r.Register("shouter", shoutingProvider); err != nil {
		t.Fatal(err)
	}
	undo()
	if got := scope.Execute(t.Context(), call); got.IsError || got.Content != "HELLO" {
		t.Fatalf("replacement provider: %+v", got)
	}
	if len(tools.Scope("other").Schemas()) != 0 {
		t.Fatal("delegation leaked outside the owner scope")
	}
	tool.Dispose()
	if len(scope.Schemas()) != 0 {
		t.Fatal("delegation tool survived unmount")
	}
	service.Dispose()
	if _, ok := Use(ctx, SubagentsKey); ok {
		t.Fatal("subagents service survived unmount")
	}
}

func TestSubagentConcurrentStarts(t *testing.T) {
	r := NewSubagentRuntime()
	if _, err := r.Start("missing", "ignored"); !errors.Is(err, ErrSubagentProviderNotFound) {
		t.Fatalf("missing provider: %v", err)
	}
	const n = 32
	ids := make(chan string, n)
	_, err := r.Register("worker", func(req SubagentRequest) (SubagentRun, error) {
		// A provider can reenter the registry while its start is in progress.
		undo, err := r.Register(req.ID, shoutingProvider)
		if err != nil {
			return SubagentRun{}, err
		}
		defer undo()
		ids <- req.ID
		return shoutingProvider(req)
	})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			if _, err := r.Start("worker", "work"); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	close(ids)
	seen := make(map[string]bool)
	for id := range ids {
		seen[id] = true
	}
	for i := 1; i <= n; i++ {
		if !seen[fmt.Sprintf("sub-%d", i)] {
			t.Errorf("missing sub-%d", i)
		}
	}
}

func TestSubagentCancelAndReadOutput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		defer close(gate)
		ctx, _ := setupSubagents(t, false, func() Model { return gateModel(gate, "too late") })
		run, err := MustUse(ctx, SubagentsKey).Start("worker", "wait")
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		child, ok := MustUse(ctx, AgentsKey).Get("sub-1")
		if !ok || child.Status() != AgentStatusRunning {
			t.Fatal("child did not enter the stream")
		}
		for _, text := range []string{"first", "latest", ""} {
			appendSessionEvent(t, child.Session(), EventAssistantMessage, map[string]any{"content": text})
		}
		appendSessionEvent(t, child.Session(), EventToolResult, map[string]any{"content": "ignore me"})
		if got := run.ReadOutput(); got != "latest" {
			t.Fatalf("live output = %q", got)
		}
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				if status, detail := run.Done(); status != JobStatusFailed || detail != context.Canceled.Error() {
					t.Errorf("canceled run = %q, %q", status, detail)
				}
			})
		}
		run.Cancel()
		wg.Wait()
		if !child.aborted.Load() || child.Status() != AgentStatusIdle {
			t.Fatal("cancellation did not stop the child agent")
		}
	})
}

func TestSubagentValidationAndStartupFailure(t *testing.T) {
	ctx, _ := setupSubagents(t, true, func() Model { return NewScriptedModel("").Stream })
	scope := MustUse(ctx, ToolsKey).Scope("a1")
	for _, key := range []string{"provider", "task", "mode"} {
		call := subagentCall("c1", "worker", "test", "foreground")
		call.Args[key] = 42
		if got := scope.Execute(t.Context(), call); !got.IsError || !strings.Contains(got.Content, "must be strings") {
			t.Errorf("non-string %s: %+v", key, got)
		}
	}
	bad := subagentCall("c2", "worker", "test", "silent")
	if got := scope.Execute(t.Context(), bad); !got.IsError || !strings.Contains(got.Content, ErrUnknownSubagentMode.Error()) {
		t.Fatalf("unknown mode: %+v", got)
	}
	missing := subagentCall("c3", "missing", "test", "background")
	if got := scope.Execute(t.Context(), missing); !got.IsError || !strings.Contains(got.Content, "missing") {
		t.Fatalf("failed start: %+v", got)
	}
	if jobs := MustUse(ctx, JobsKey).ListFor("a1"); len(jobs) != 0 {
		t.Fatalf("failed start published jobs: %+v", jobs)
	}
	if got := scope.Execute(t.Context(), subagentCall("c4", "worker", "test", "foreground")); got.IsError || got.Content != "(no reply)" {
		t.Fatalf("empty reply: %+v", got)
	}
}

func TestSubagentInProcessServices(t *testing.T) {
	ctx := NewContext()
	provider := InProcessSubagentProvider(ctx, func() Model { return NewScriptedModel("ok").Stream })
	req := SubagentRequest{ID: "child", Task: "test"}
	for _, service := range []struct {
		name   string
		plugin func(*Context) error
	}{
		{"sessions", SessionLogPlugin},
		{"agents", AgentLoopPlugin},
		{"tools", ToolsPlugin},
	} {
		if _, err := provider(req); err == nil || !strings.Contains(err.Error(), service.name) {
			t.Fatalf("missing %s: %v", service.name, err)
		}
		mountCapability(t, ctx, service.name, service.plugin)
	}
	run, err := provider(req)
	if err != nil {
		t.Fatal(err)
	}
	if status, detail := run.Done(); status != JobStatusCompleted || detail != "" || run.ReadOutput() != "ok" {
		t.Fatalf("run without system prompt: %q, %q, %q", status, detail, run.ReadOutput())
	}
}

func TestSubagentToolsRejectEmptyOwner(t *testing.T) {
	ctx := NewContext()
	mountCapability(t, ctx, "tools", ToolsPlugin)
	if _, err := ctx.Plugin("subagent tools", SubagentToolsPlugin(JobOwner{})); err == nil {
		t.Error("accepted empty owner")
	}
	if got := MustUse(ctx, ToolsKey).Schemas(""); len(got) != 0 {
		t.Fatalf("global tools = %v", got)
	}
}
