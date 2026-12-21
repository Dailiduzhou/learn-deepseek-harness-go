package harness

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

func checkSchedulerSteps(t *testing.T, s *Session, want ...any) {
	t.Helper()
	log := s.Log()
	var reasons []any
	for _, e := range log {
		if e.Type == EventStepEnd {
			reason, ok := e.Payload["reason"]
			if !ok {
				t.Fatalf("missing step reason in %+v", e)
			}
			reasons = append(reasons, reason)
		}
	}
	if !slices.Equal(reasons, want) {
		t.Fatalf("step reasons = %v, want %v", reasons, want)
	}
	if len(log) < 2 || log[len(log)-2].Type != EventStepEnd || log[len(log)-1].Type != EventTurnEnd {
		t.Fatalf("unexpected turn ending: %+v", log)
	}
}

func waitForSchedulerSignal(t *testing.T, ch <-chan struct{}, signal string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Errorf("timed out waiting for %s", signal)
	}
}

func TestSchedulerBatches(t *testing.T) {
	r := NewToolRegistry()
	var logged, inFlight, finished atomic.Int32
	s := NewSession("batches", func(_ *Session, e SessionEvent) {
		switch e.Type {
		case EventToolCall:
			logged.Add(1)
		case EventToolResult:
			if got := finished.Load(); got != 4 {
				t.Errorf("logged a result with only %d tools finished", got)
			}
		}
	})
	slowStarted := make(chan struct{})
	quickDone := make(chan struct{})
	// Release slow only after quick's body has returned.
	r.Post(func(_ context.Context, call ToolCall, _ ToolResult) *ToolResult {
		want := []string{"quick", "slow", "solo", "after"}
		if i := finished.Add(1) - 1; i >= 4 || call.Name != want[i] {
			t.Errorf("%s finished at position %d, want %v", call.Name, i, want)
		}
		if call.Name == "quick" {
			close(quickDone)
		}
		return nil
	})
	gauged := func(body func(int32) string) func(context.Context, map[string]any) (string, error) {
		return func(context.Context, map[string]any) (string, error) {
			if got := logged.Load(); got != 4 {
				t.Errorf("started with only %d calls logged", got)
			}
			seen := inFlight.Add(1)
			defer inFlight.Add(-1)
			return body(seen), nil
		}
	}
	registerTool(t, r, ToolDefinition{Name: "slow", IsConcurrencySafe: true, Execute: gauged(func(int32) string {
		close(slowStarted)
		waitForSchedulerSignal(t, quickDone, "quick to finish")
		return "overlapped with quick"
	})})
	registerTool(t, r, ToolDefinition{Name: "quick", IsConcurrencySafe: true, Execute: gauged(func(int32) string {
		waitForSchedulerSignal(t, slowStarted, "slow to start")
		if got := inFlight.Load(); got != 2 {
			t.Errorf("expected slow and quick in flight, got %d", got)
		}
		return "overlapped with slow"
	})})
	registerTool(t, r, ToolDefinition{Name: "solo", Execute: gauged(func(seen int32) string {
		if got := finished.Load(); got != 2 {
			t.Errorf("solo started after %d completions, want 2", got)
		}
		return fmt.Sprintf("ran alone: %t", seen == 1)
	})})
	registerTool(t, r, ToolDefinition{Name: "after", IsConcurrencySafe: true, Execute: gauged(func(seen int32) string {
		return fmt.Sprintf("solo finished first: %t, alone: %t", finished.Load() == 3, seen == 1)
	})})

	model := toolScript(ToolCall{"c1", "slow", nil}, ToolCall{"c2", "quick", nil},
		ToolCall{"c3", "solo", nil}, ToolCall{"c4", "after", nil})
	sendTurn(t, NewAgent(s, model, WithTools(r.Scope("a"))), "run everything")
	var rows []string
	for _, e := range s.Log() {
		if e.Type == EventStepEnd {
			break
		}
		if e.Type == EventToolCall {
			rows = append(rows, fmt.Sprintf("%s %v", e.Type, e.Payload["id"]))
		} else if len(rows) > 0 {
			rows = append(rows, e.Type)
		}
	}
	want := []string{"tool/call c1", "tool/call c2", "tool/call c3", "tool/call c4",
		"tool/result", "tool/result", "tool/result", "tool/result"}
	if !slices.Equal(rows, want) {
		t.Fatalf("tool rows = %v, want %v", rows, want)
	}
	checkToolResults(t, s,
		ToolResult{"c1", "slow", false, "overlapped with quick"},
		ToolResult{"c2", "quick", false, "overlapped with slow"},
		ToolResult{"c3", "solo", false, "ran alone: true"},
		ToolResult{"c4", "after", false, "solo finished first: true, alone: true"},
	)
	checkSchedulerSteps(t, s, nil, "completed")
}

func TestSchedulerAbortMidBatch(t *testing.T) {
	r := NewToolRegistry()
	s := NewSession("abort", nil)
	model := toolScript(ToolCall{"c1", "stop", nil}, ToolCall{"c2", "sibling", nil},
		ToolCall{"c3", "late", nil}, ToolCall{"c4", "last", nil})
	agent := NewAgent(s, model, WithTools(r.Scope("a")))
	stopped := make(chan struct{})
	registerTool(t, r, ToolDefinition{Name: "stop", IsConcurrencySafe: true, Execute: func(ctx context.Context, _ map[string]any) (string, error) {
		agent.Cancel()
		close(stopped)
		// A rejected Send must not clear cancellation for the active turn.
		if err := agent.Send(ctx, "busy"); err != ErrAgentBusy {
			t.Errorf("nested Send error = %v, want ErrAgentBusy", err)
		}
		return "stopping", nil
	}})
	registerTool(t, r, ToolDefinition{Name: "sibling", IsConcurrencySafe: true, Execute: func(context.Context, map[string]any) (string, error) {
		waitForSchedulerSignal(t, stopped, "agent cancellation")
		return "kept running", nil
	}})
	var skippedRuns atomic.Int32
	skipped := func(context.Context, map[string]any) (string, error) {
		skippedRuns.Add(1)
		return "must not run", nil
	}
	registerTool(t, r, ToolDefinition{Name: "late", Execute: skipped})
	registerTool(t, r, ToolDefinition{Name: "last", IsConcurrencySafe: true, Execute: skipped})

	sendTurn(t, agent, "stop everything")
	if got := skippedRuns.Load(); got != 0 {
		t.Fatalf("ran %d calls behind the barrier", got)
	}
	checkToolResults(t, s,
		ToolResult{"c1", "stop", false, "stopping"},
		ToolResult{"c2", "sibling", false, "kept running"},
		ToolResult{"c3", "late", true, "aborted before dispatch"},
		ToolResult{"c4", "last", true, "aborted before dispatch"},
	)
	checkSchedulerSteps(t, s, "aborted")
	var ids []string
	for _, m := range s.DeriveToolMessages() {
		if m.Role == RoleTool {
			ids = append(ids, m.CallID)
		}
	}
	if !slices.Equal(ids, []string{"c1", "c2", "c3", "c4"}) {
		t.Fatalf("derived tool call IDs = %v", ids)
	}
	sendTurn(t, agent, "still there?")
	checkSchedulerSteps(t, s, "aborted", "completed")
}

func TestSchedulerContextCancelBeforeNextBatch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r := NewToolRegistry()
	registerTool(t, r, ToolDefinition{Name: "cancel", IsConcurrencySafe: true, Execute: func(context.Context, map[string]any) (string, error) {
		cancel()
		return "canceled", nil
	}})
	registerTool(t, r, ToolDefinition{Name: "sibling", IsConcurrencySafe: true, Execute: func(ctx context.Context, _ map[string]any) (string, error) {
		waitForSchedulerSignal(t, ctx.Done(), "context cancellation")
		return "finished", nil
	}})
	registerTool(t, r, ToolDefinition{Name: "late", Execute: func(context.Context, map[string]any) (string, error) {
		t.Error("started a new batch after context cancellation")
		return "", nil
	}})
	s := NewSession("context", nil)
	model := toolScript(ToolCall{"c1", "cancel", nil}, ToolCall{"c2", "sibling", nil}, ToolCall{"c3", "late", nil})
	agent := NewAgent(s, model, WithTools(r.Scope("a")))
	if err := agent.Send(ctx, "cancel"); err != nil {
		t.Fatal(err)
	}
	checkToolResults(t, s,
		ToolResult{"c1", "cancel", false, "canceled"},
		ToolResult{"c2", "sibling", false, "finished"},
		ToolResult{"c3", "late", true, AbortedBeforeDispatch},
	)
	checkSchedulerSteps(t, s, "aborted")
}

func TestSchedulerContextCanceledBeforeDispatch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s := NewSession("canceled", nil)
	calls := []ToolCall{{"c1", "first", nil}, {"c2", "second", nil}}
	if err := executeToolCalls(ctx, s, nil, calls, nil); err != nil {
		t.Fatal(err)
	}
	checkToolResults(t, s,
		ToolResult{"c1", "first", true, AbortedBeforeDispatch},
		ToolResult{"c2", "second", true, AbortedBeforeDispatch},
	)
}

func TestSchedulerUnknownToolIsBarrier(t *testing.T) {
	r := NewToolRegistry()
	for _, name := range []string{"safe1", "safe2"} {
		tool := constantTool(name, name)
		tool.IsConcurrencySafe = true
		registerTool(t, r, tool)
	}
	var finished atomic.Int32
	r.Post(func(context.Context, ToolCall, ToolResult) *ToolResult {
		finished.Add(1)
		return nil
	})
	// The scheduler checks for cancellation once before each batch.
	var beforeBatch []int32
	aborted := func() bool {
		beforeBatch = append(beforeBatch, finished.Load())
		return false
	}
	s := NewSession("unknown", nil)
	calls := []ToolCall{{"c1", "safe1", nil}, {"c2", "unknown", nil}, {"c3", "safe2", nil}}
	if err := executeToolCalls(t.Context(), s, r.Scope("a"), calls, aborted); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(beforeBatch, []int32{0, 1, 2}) {
		t.Fatalf("completed calls before each batch = %v, want [0 1 2]", beforeBatch)
	}
	checkToolResults(t, s,
		ToolResult{"c1", "safe1", false, "safe1"},
		ToolResult{"c2", "unknown", true, `unknown tool "unknown"`},
		ToolResult{"c3", "safe2", false, "safe2"},
	)
}

func TestSchedulerScopedSafety(t *testing.T) {
	r := NewToolRegistry()
	tool := constantTool("read", "global")
	tool.IsConcurrencySafe = true
	registerTool(t, r, tool)
	a, b := r.Scope("a"), r.Scope("b")
	call := ToolCall{Name: "read"}
	undo, err := a.Register(constantTool("read", "local"))
	if err != nil {
		t.Fatal(err)
	}
	if a.IsSafe(call) || !b.IsSafe(call) {
		t.Fatal("local exclusive definition should shadow the safe global only in a")
	}
	undo()
	if !a.IsSafe(call) {
		t.Fatal("expected safe global after removing the local definition")
	}
	a.Restrict(nil)
	if a.IsSafe(call) || !b.IsSafe(call) {
		t.Fatal("restricted tool should be exclusive only in a")
	}
}

func TestSchedulerPinsPreparedDefinition(t *testing.T) {
	r := NewToolRegistry()
	scope := r.Scope("a")
	safe := constantTool("read", "prepared")
	safe.IsConcurrencySafe = true
	undo := registerTool(t, r, safe)
	calls := []ToolCall{{ID: "c1", Name: "read"}, {ID: "c2", Name: "read"}}
	s := NewSession("replacement", nil)
	// The cancellation check runs between preparation and dispatch.
	batches := 0
	beforeBatch := func() bool {
		batches++
		undo()
		registerTool(t, r, constantTool("read", "exclusive"))
		return false
	}
	if err := executeToolCalls(t.Context(), s, scope, calls, beforeBatch); err != nil {
		t.Fatal(err)
	}
	checkToolResults(t, s, ToolResult{"c1", "read", false, "prepared"}, ToolResult{"c2", "read", false, "prepared"})
	if got := scope.Execute(t.Context(), calls[0]); batches != 1 || got.Content != "exclusive" {
		t.Fatalf("batches = %d, next call = %+v", batches, got)
	}
}
