package harness

import (
	"context"
	"errors"
	"iter"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"
)

func sendTurn(t *testing.T, agent *Agent, text string) {
	t.Helper()
	if err := agent.Send(t.Context(), text); err != nil {
		t.Fatalf("Send(%q): %v", text, err)
	}
	if got := agent.Status(); got != AgentStatusIdle {
		t.Fatalf("status after Send(%q) = %q", text, got)
	}
}

func checkHeaderCounts(t *testing.T, s *Session, want ...float64) {
	t.Helper()
	var got []float64
	for _, e := range s.Log() {
		if e.Type == EventRequestHeader {
			got = append(got, e.Payload["messages"].(float64))
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("request message counts = %v, want %v", got, want)
	}
}

func TestAgentLoopSingleTurn(t *testing.T) {
	s := NewSession("s1", nil)
	agent := NewAgent(s, NewScriptedModel("Hello.").Stream)
	if agent.Session() != s || agent.Status() != AgentStatusIdle {
		t.Fatal("expected an idle agent attached to s1")
	}
	sendTurn(t, agent, "hi")
	want := []SessionEvent{
		{0, "turn/start", map[string]any{}, nil},
		{1, "step/start", map[string]any{}, nil},
		{2, "user/message", map[string]any{"content": "hi"}, AppendSurfaceOp()},
		{3, "request/header", map[string]any{"messages": float64(1)}, nil},
		{4, "assistant/chunk", map[string]any{"text": "He"}, nil},
		{5, "assistant/chunk", map[string]any{"text": "ll"}, nil},
		{6, "assistant/chunk", map[string]any{"text": "o."}, nil},
		{7, "assistant/message", map[string]any{"content": "Hello."}, AppendSurfaceOp()},
		{8, "step/end", map[string]any{"reason": "completed"}, nil},
		{9, "turn/end", map[string]any{}, nil},
	}
	if got := s.Log(); !reflect.DeepEqual(got, want) {
		t.Fatalf("turn log = %+v, want %+v", got, want)
	}
	if got := s.DeriveMessages(); !slices.Equal(got, []Message{{RoleUser, "hi"}, {RoleAssistant, "Hello."}}) {
		t.Fatalf("derived messages = %v", got)
	}
}

func TestAgentLoopRederivation(t *testing.T) {
	s := NewSession("s1", nil)
	model := NewScriptedModel("Hello.", "Now this.", "The summary says 42.")
	var lastRequest ModelRequest
	agent := NewAgent(s, func(ctx context.Context, req ModelRequest) iter.Seq2[StreamEvent, error] {
		lastRequest = req
		return model.Stream(ctx, req)
	})
	sendTurn(t, agent, "hi")
	sendTurn(t, agent, "and now?")
	checkHeaderCounts(t, s, 1, 3)

	const summary = "Summary: greeted twice."
	compactSession(t, s, summary, ReplaceSurfaceOp(0, s.Len()))
	sendTurn(t, agent, "what did we say?")
	checkHeaderCounts(t, s, 1, 3, 2)
	want := []Message{{RoleUser, summary}, {RoleUser, "what did we say?"}}
	if !slices.Equal(lastRequest.Messages, want) {
		t.Fatalf("request after compaction = %v, want %v", lastRequest.Messages, want)
	}
}

func TestAgentLoopResume(t *testing.T) {
	s := NewSession("original", nil)
	agent := NewAgent(s, NewScriptedModel("Hello.", "Now this.").Stream)
	sendTurn(t, agent, "hi")
	replayed := NewSession("replayed", nil)
	for _, e := range s.Log() {
		if _, err := replayed.AppendWithOp(e.Type, e.Payload, e.SurfaceOp); err != nil {
			t.Fatal(err)
		}
	}
	resumed := NewAgent(replayed, NewScriptedModel("Now this.").Stream)
	mark := s.Len()
	sendTurn(t, agent, "and now?")
	sendTurn(t, resumed, "and now?")
	if got, want := replayed.Log()[mark:], s.Log()[mark:]; !reflect.DeepEqual(got, want) {
		t.Fatalf("resumed rows = %+v, want %+v", got, want)
	}
	if got, want := replayed.DeriveMessages(), s.DeriveMessages(); !slices.Equal(got, want) {
		t.Fatalf("resumed messages = %v, want %v", got, want)
	}
}

func TestAgentLoopCrashMidStep(t *testing.T) {
	dropped := errors.New("wire dropped")
	s := NewSession("s1", nil)
	agent := NewAgent(s, func(context.Context, ModelRequest) iter.Seq2[StreamEvent, error] {
		return func(yield func(StreamEvent, error) bool) {
			if yield(StreamEvent{Kind: StreamEventChunk, Chunk: "Hal"}, nil) {
				if yield(StreamEvent{}, dropped) {
					t.Error("agent kept reading after the stream error")
				}
			}
		}
	})
	if err := agent.Send(t.Context(), "hi"); !errors.Is(err, dropped) {
		t.Fatalf("Send error = %v, want %v", err, dropped)
	}
	log := s.Log()
	if agent.Status() != AgentStatusIdle || len(log) != 5 ||
		log[1].Type != EventStepStart || log[2].Type != EventUserMessage || log[3].Type != EventRequestHeader ||
		log[4].Type != EventAssistantChunk || log[4].Payload["text"] != "Hal" {
		t.Fatalf("status = %q, partial log = %+v", agent.Status(), log)
	}

	agent.SetModel(NewScriptedModel("Hello again.").Stream)
	sendTurn(t, agent, "hi again")
	checkHeaderCounts(t, s, 1, 2)
	want := []Message{{RoleUser, "hi"}, {RoleUser, "hi again"}, {RoleAssistant, "Hello again."}}
	if got := s.DeriveMessages(); !slices.Equal(got, want) {
		t.Fatalf("messages after recovery = %v, want %v", got, want)
	}
}

func TestAgentLoopMissingFinalMessage(t *testing.T) {
	for _, kind := range []StreamEventKind{StreamEventChunk, StreamEventMessage} {
		t.Run(string(kind), func(t *testing.T) {
			s := NewSession("s1", nil)
			agent := NewAgent(s, func(context.Context, ModelRequest) iter.Seq2[StreamEvent, error] {
				return func(yield func(StreamEvent, error) bool) {
					yield(StreamEvent{Kind: kind, Chunk: "partial"}, nil)
				}
			})
			if err := agent.Send(t.Context(), "hi"); err == nil || agent.Status() != AgentStatusIdle {
				t.Fatalf("incomplete stream: err = %v, status = %q", err, agent.Status())
			}
			for _, e := range s.Log() {
				if e.Type == EventAssistantMessage || e.Type == EventStepEnd || e.Type == EventTurnEnd {
					t.Fatalf("unexpected row after incomplete stream: %+v", e)
				}
			}
		})
	}
}

func TestAgentLoopQueuedSend(t *testing.T) {
	s := NewSession("s1", nil)
	agent := NewAgent(s, nil)
	agent.SetModel(func(ctx context.Context, req ModelRequest) iter.Seq2[StreamEvent, error] {
		if got := agent.Status(); got != AgentStatusRunning {
			t.Fatalf("in-model status = %q", got)
		}
		agent.SetModel(NewScriptedModel("Again.").Stream)
		mark := s.Len()
		if err := agent.Send(ctx, "again"); err != nil {
			t.Fatalf("nested Send error = %v", err)
		}
		if s.Len() != mark {
			t.Fatal("nested Send wrote to the log")
		}
		return NewScriptedModel("Hello.").Stream(ctx, req)
	})
	sendTurn(t, agent, "hi")
	var users []string
	for _, e := range s.Log() {
		if e.Type == EventUserMessage {
			users = append(users, e.Payload["content"].(string))
		}
	}
	if !slices.Equal(users, []string{"hi", "again"}) {
		t.Fatalf("user rows = %v", users)
	}
}

func TestAgentLoopPlugin(t *testing.T) {
	ctx := NewContext()
	sessions, err := ctx.Plugin("sessions", SessionLogPlugin)
	if err != nil {
		t.Fatal(err)
	}
	defer sessions.Dispose()
	mount, err := ctx.Plugin("agents", AgentLoopPlugin)
	if err != nil {
		t.Fatal(err)
	}
	defer mount.Dispose()
	s, err := MustUse(ctx, SessionsKey).Create("s1")
	if err != nil {
		t.Fatal(err)
	}
	registry := MustUse(ctx, AgentsKey)
	if _, ok := registry.Get("a1"); ok {
		t.Fatal("unexpected agent in new registry")
	}
	model := NewScriptedModel("Hello.").Stream
	agent, err := registry.Create("a1", s, model)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Create("a1", s, model); !errors.Is(err, ErrAgentExists) {
		t.Fatalf("duplicate Create error = %v", err)
	}
	if got, ok := registry.Get("a1"); !ok || got != agent {
		t.Fatal("duplicate Create replaced the original agent")
	}
	sendTurn(t, agent, "hi")
	mount.Dispose()
	if _, ok := Use(ctx, AgentsKey); ok {
		t.Fatal("agents service survived unmount")
	}
	if _, ok := Use(ctx, SessionsKey); !ok {
		t.Fatal("unmount removed the sessions service")
	}
}

func TestAgentLoopConcurrentSendAndSetModel(t *testing.T) {
	s := NewSession("s1", nil)
	started := make(chan struct{})
	resume := make(chan struct{})
	agent := NewAgent(s, func(ctx context.Context, req ModelRequest) iter.Seq2[StreamEvent, error] {
		close(started)
		<-resume
		return NewScriptedModel("first").Stream(ctx, req)
	})
	done := make(chan error, 1)
	go func() { done <- agent.Send(t.Context(), "hi") }()
	<-started
	var wg sync.WaitGroup
	next := NewScriptedModel(slices.Repeat([]string{"second"}, 9)...).Stream
	for range 8 {
		wg.Go(func() {
			agent.SetModel(next)
			if err := agent.Send(t.Context(), "again"); err != nil {
				t.Errorf("concurrent Send error = %v", err)
			}
		})
	}
	wg.Wait()
	close(resume)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	sendTurn(t, agent, "next")
	want := []Message{{RoleUser, "hi"}, {RoleAssistant, "first"}}
	for range 8 {
		want = append(want, Message{RoleUser, "again"}, Message{RoleAssistant, "second"})
	}
	want = append(want, Message{RoleUser, "next"}, Message{RoleAssistant, "second"})
	if got := s.DeriveMessages(); !slices.Equal(got, want) {
		t.Fatalf("messages = %v, want %v", got, want)
	}
}

func TestAgentRegistryOptionCanGet(t *testing.T) {
	r := NewAgentRegistry()
	done := make(chan error, 1)
	go func() {
		_, err := r.Create("a", NewSession("s", nil), nil, func(*Agent) {
			if _, ok := r.Get("a"); ok {
				t.Error("published agent before applying options")
			}
		})
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Get blocked inside an agent option")
	}
}

func TestAgentLoopPanicRestoresIdle(t *testing.T) {
	s := NewSession("panic", nil)
	a := NewAgent(s, func(context.Context, ModelRequest) iter.Seq2[StreamEvent, error] {
		panic("model failed")
	})
	func() {
		defer func() {
			if got := recover(); got != "model failed" {
				t.Fatalf("model panic = %v", got)
			}
		}()
		_ = a.Send(t.Context(), "first")
	}()
	if got := a.Status(); got != AgentStatusIdle {
		t.Fatalf("status after panic = %q", got)
	}
	a.SetModel(NewScriptedModel("recovered").Stream)
	sendTurn(t, a, "retry")
	if last, ok := s.Event(s.Len() - 1); !ok || last.Type != EventTurnEnd {
		t.Fatalf("retry did not finish: %+v", last)
	}
}
