package harness

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
)

type inboxTurn struct {
	users   []string
	reasons []any
}

func checkInboxTurns(t *testing.T, s *Session, want ...inboxTurn) {
	t.Helper()
	var got []inboxTurn
	var turn *inboxTurn
	for _, e := range s.Log() {
		if e.Type == EventTurnStart {
			if turn != nil {
				t.Fatal("turn started before previous turn ended")
			}
			turn = &inboxTurn{}
		}
		if turn == nil {
			t.Fatalf("event outside turn: %+v", e)
		}
		switch e.Type {
		case EventUserMessage:
			turn.users = append(turn.users, e.Payload["content"].(string))
		case EventStepEnd:
			reason, ok := e.Payload["reason"]
			if !ok {
				t.Fatal("missing step reason")
			}
			turn.reasons = append(turn.reasons, reason)
		case EventTurnEnd:
			got = append(got, *turn)
			turn = nil
		}
	}
	if turn != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("closed turns = %+v, open = %+v, want %+v", got, turn, want)
	}
}

func TestInboxTwoTargets(t *testing.T) {
	s := NewSession("read", nil)
	r := NewToolRegistry()
	model := NewScriptedModelWithResponses(
		ScriptedResponse{ToolCalls: []ToolCall{{ID: "1", Name: "read"}}},
		ScriptedResponse{Text: "Found dates."},
		ScriptedResponse{Text: "Summary."},
		ScriptedResponse{Text: "Goodbye."},
	)
	agent := NewAgent(s, model.Stream, WithTools(r.Scope("a")))
	const steer = "while reading: also check the dates"
	const summary = "queued: summarize everything"
	const goodbye = "queued: then say goodbye"
	registerTool(t, r, ToolDefinition{Name: "read", Execute: func(ctx context.Context, _ map[string]any) (string, error) {
		if err := agent.Steer(ctx, steer); err != nil {
			t.Error(err)
		}
		if err := agent.Followup(ctx, summary); err != nil {
			t.Error(err)
		}
		if err := agent.Followup(ctx, goodbye); err != nil {
			t.Error(err)
		}
		return "note", nil
	}})
	sendTurn(t, agent, "read my note")
	checkInboxTurns(t, s,
		inboxTurn{[]string{"read my note", steer}, []any{nil, "completed"}},
		inboxTurn{[]string{summary}, []any{"completed"}},
		inboxTurn{[]string{goodbye}, []any{"completed"}},
	)
	var kinds []string
	for _, e := range s.Log() {
		kinds = append(kinds, e.Type)
	}
	i := slices.Index(kinds, EventToolResult)
	if i < 0 || !slices.Equal(kinds[i:i+4], []string{"tool/result", "step/end", "step/start", "user/message"}) {
		t.Fatalf("unexpected claim boundary: %v", kinds)
	}
}

func TestInboxInjectParks(t *testing.T) {
	s := NewSession("inject", nil)
	agent := NewAgent(s, NewScriptedModel("Hello.").Stream)
	const parked = "context: the sky is plaid"
	if err := agent.Inject(parked); err != nil {
		t.Fatal(err)
	}
	if len(s.Log()) != 0 || agent.Status() != AgentStatusIdle || !agent.Inbox().Has(InboxTargetNextStep) {
		t.Fatalf("injection did not park: %+v", s.Log())
	}
	sendTurn(t, agent, "greet me")
	checkInboxTurns(t, s, inboxTurn{[]string{parked, "greet me"}, []any{"completed"}})
	want := []Message{{RoleUser, parked}, {RoleUser, "greet me"}, {RoleAssistant, "Hello."}}
	if got := s.DeriveMessages(); !slices.Equal(got, want) {
		t.Fatalf("messages = %v", got)
	}
	checkHeaderCounts(t, s, 2)
}

func TestInboxTurnCloseRecheck(t *testing.T) {
	bus := NewContext()
	s, err := NewSessionStore(bus).Create("steer")
	if err != nil {
		t.Fatal(err)
	}
	agent := NewAgent(s, NewScriptedModel("first answer", "second answer").Stream)
	const steer = "wait, one more thing"
	_, err = bus.On(SessionEventTopic, func(args ...any) {
		e := args[1].(SessionEvent)
		if e.Type == EventAssistantMessage && e.Payload["content"] == "first answer" {
			if err := agent.Steer(t.Context(), steer); err != nil {
				t.Error(err)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	sendTurn(t, agent, "hi")
	checkInboxTurns(t, s, inboxTurn{[]string{"hi", steer}, []any{"completed", "completed"}})
}

func TestInboxCancelClearsInbox(t *testing.T) {
	s := NewSession("stop", nil)
	r := NewToolRegistry()
	agent := NewAgent(s, toolScript(ToolCall{ID: "1", Name: "stop"}), WithTools(r.Scope("a")))
	registerTool(t, r, ToolDefinition{Name: "stop", Execute: func(ctx context.Context, _ map[string]any) (string, error) {
		if err := agent.Steer(ctx, "stale steering"); err != nil {
			t.Error(err)
		}
		if err := agent.Followup(ctx, "stale prompt"); err != nil {
			t.Error(err)
		}
		agent.Cancel()
		return "stopping", nil
	}})
	sendTurn(t, agent, "stop")
	first := inboxTurn{[]string{"stop"}, []any{"aborted"}}
	checkInboxTurns(t, s, first)
	checkSchedulerSteps(t, s, "aborted")
	if agent.Inbox().Has(InboxTargetNextTurn) || agent.Inbox().Has(InboxTargetNextStep) {
		t.Fatal("pending input survived cancellation")
	}
	sendTurn(t, agent, "still there?")
	checkInboxTurns(t, s, first, inboxTurn{[]string{"still there?"}, []any{"completed"}})
	if strings.Contains(fmt.Sprint(s.Log()), "stale") {
		t.Fatal("canceled input entered the log")
	}
}

func TestInboxUnknownTarget(t *testing.T) {
	box := NewInbox()
	if err := box.Insert("bogus", nil); !errors.Is(err, ErrUnknownInboxTarget) || box.Has("bogus") {
		t.Fatalf("invalid insert: %v", err)
	}
}

func TestInboxPayloadIsolation(t *testing.T) {
	box := NewInbox()
	nested := map[string]any{"value": "original"}
	msg := map[string]any{"items": []any{nested}}
	if err := box.Insert(InboxTargetNextStep, msg); err != nil {
		t.Fatal(err)
	}
	nested["value"] = "changed"
	delete(msg, "items")
	got := box.Claim(InboxTargetNextStep)
	want := []map[string]any{{"items": []any{map[string]any{"value": "original"}}}}
	if !reflect.DeepEqual(got, want) || box.Has(InboxTargetNextStep) {
		t.Fatalf("claim = %v", got)
	}
}

func TestInboxTurnEndWakeup(t *testing.T) {
	var agent *Agent
	ends := 0
	s := NewSession("late", func(_ *Session, e SessionEvent) {
		if e.Type != EventTurnEnd {
			return
		}
		ends++
		switch ends {
		case 1:
			if err := agent.Steer(t.Context(), "late steer"); err != nil {
				t.Error(err)
			}
		case 2:
			if err := agent.Inject("parked"); err != nil {
				t.Error(err)
			}
		}
	})
	agent = NewAgent(s, NewScriptedModel("first", "second").Stream)
	sendTurn(t, agent, "hi")
	checkInboxTurns(t, s, inboxTurn{[]string{"hi"}, []any{"completed"}}, inboxTurn{[]string{"late steer"}, []any{"completed"}})
	if !agent.Inbox().Has(InboxTargetNextStep) {
		t.Fatal("late injection should remain parked")
	}
}

func TestInboxConcurrentWakeup(t *testing.T) {
	const n = 24
	s := NewSession("concurrent", nil)
	agent := NewAgent(s, NewScriptedModel(slices.Repeat([]string{"ok"}, 3*n+1)...).Stream)
	var wg sync.WaitGroup
	start := make(chan struct{})
	want := make(map[string]int)
	for i := range n {
		for name, send := range map[string]func(string) error{
			"follow": func(text string) error { return agent.Followup(t.Context(), text) },
			"steer":  func(text string) error { return agent.Steer(t.Context(), text) },
			"inject": agent.Inject,
		} {
			text := fmt.Sprintf("%s-%d", name, i)
			want[text] = 1
			wg.Go(func() {
				<-start
				if err := send(text); err != nil {
					t.Errorf("%s: %v", text, err)
				}
			})
		}
	}
	close(start)
	wg.Wait()
	if agent.Status() != AgentStatusIdle || agent.Inbox().Has(InboxTargetNextTurn) {
		t.Fatal("followups did not drain")
	}
	seen := make(map[string]int)
	for _, e := range s.Log() {
		if e.Type == EventUserMessage {
			seen[e.Payload["content"].(string)]++
		}
	}
	for text := range want {
		if !strings.HasPrefix(text, "inject-") && seen[text] != 1 {
			t.Fatalf("%s seen %d times before flush", text, seen[text])
		}
	}
	// An injection may have arrived after the final waking sender returned.
	sendTurn(t, agent, "flush")
	want["flush"] = 1
	clear(seen)
	for _, e := range s.Log() {
		if e.Type == EventUserMessage {
			seen[e.Payload["content"].(string)]++
		}
	}
	if !reflect.DeepEqual(seen, want) || agent.Inbox().Has(InboxTargetNextStep) {
		t.Fatalf("input counts = %v, want %v", seen, want)
	}
}
