package harness

import (
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"slices"
	"sync"
	"testing"
)

func appendSessionEvent(t *testing.T, s *Session, kind string, payload map[string]any) SessionEvent {
	t.Helper()
	event, err := s.Append(kind, payload)
	if err != nil {
		t.Fatal(err)
	}
	return event
}

func TestSessionLogPlugin(t *testing.T) {
	ctx := NewContext()
	fiber, err := ctx.Plugin("session-log", SessionLogPlugin)
	if err != nil {
		t.Fatal(err)
	}
	store := MustUse(ctx, SessionsKey)
	if _, err := ctx.Plugin("duplicate", SessionLogPlugin); !errors.Is(err, ErrServiceAlreadyProvided) {
		t.Fatalf("second mount error = %v", err)
	}
	if _, ok := store.Get("s1"); ok {
		t.Fatal("unexpected session before Create")
	}
	s, err := store.Create("s1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Create("s1"); !errors.Is(err, ErrSessionExists) {
		t.Fatalf("duplicate Create error = %v", err)
	}
	if got, ok := store.Get("s1"); !ok || got != s || s.ID() != "s1" {
		t.Fatal("original session missing after duplicate Create")
	}
	fiber.Dispose()
	if _, ok := Use(ctx, SessionsKey); ok {
		t.Fatal("sessions service survived disposal")
	}
}

func TestSessionLogStream(t *testing.T) {
	ctx := NewContext()
	store := NewSessionStore(ctx)
	s, err := store.Create("s1")
	if err != nil {
		t.Fatal(err)
	}
	var feed []SessionEvent
	_, err = ctx.On(SessionEventTopic, func(args ...any) {
		source := args[0].(*Session)
		event := args[1].(SessionEvent)
		if got, ok := store.Get(source.ID()); !ok || got != source || source != s {
			t.Error("unexpected event source")
		}
		if len(source.Log()) != event.Seq+1 || len(source.DeriveMessages()) != len(source.Surface()) {
			t.Errorf("incomplete commit at seq %d", event.Seq)
		}
		feed = append(feed, event)
	})
	if err != nil {
		t.Fatal(err)
	}
	appendSessionEvent(t, s, EventUserMessage, map[string]any{"content": "hi"})
	model := NewScriptedModel("Hello, reader.")
	for part, err := range model.Stream(t.Context(), ModelRequest{Messages: s.DeriveMessages()}) {
		if err != nil {
			t.Fatal(err)
		}
		switch part.Kind {
		case StreamEventChunk:
			appendSessionEvent(t, s, EventAssistantChunk, map[string]any{"content": part.Chunk})
		case StreamEventMessage:
			appendSessionEvent(t, s, EventAssistantMessage, map[string]any{"content": part.Message.Content})
		}
	}
	appendSessionEvent(t, s, EventToolResult, map[string]any{"content": "42"})
	log := s.Log()
	n := len(log)
	if n < 6 || s.Len() != n {
		t.Fatalf("log length = %d, Len = %d", n, s.Len())
	}
	for i, event := range log {
		if event.Seq != i || (i > 0 && i < n-2 && event.Type != EventAssistantChunk) {
			t.Fatalf("unexpected row %d: %+v", i, event)
		}
	}
	if got := s.Surface(); !slices.Equal(got, []int{0, n - 2, n - 1}) {
		t.Fatalf("surface = %v", got)
	}
	want := []Message{
		{Role: RoleUser, Content: "hi"},
		{Role: RoleAssistant, Content: "Hello, reader."},
		{Role: RoleTool, Content: "42"},
	}
	if got := s.DeriveMessages(); !slices.Equal(got, want) {
		t.Fatalf("messages = %v", got)
	}
	appendSessionEvent(t, s, EventUserMessage, map[string]any{"content": "again"})
	want = append(want, Message{Role: RoleUser, Content: "again"})
	if got := s.DeriveMessages(); !slices.Equal(got, want) {
		t.Fatalf("updated messages = %v", got)
	}
	if !reflect.DeepEqual(feed, s.Log()) {
		t.Fatalf("feed = %v, log = %v", feed, s.Log())
	}
}

func TestSessionLogSnapshots(t *testing.T) {
	rewrite := func(p map[string]any) {
		p["content"] = "rewritten"
		p["nested"].([]any)[0].(map[string]any)["number"] = 99
	}
	s := NewSession("s", func(_ *Session, e SessionEvent) { rewrite(e.Payload) })
	input := map[string]any{"content": "hi", "nested": []any{map[string]any{"number": 1}}}
	event := appendSessionEvent(t, s, EventUserMessage, input)
	want := map[string]any{"content": "hi", "nested": []any{map[string]any{"number": float64(1)}}}
	if !reflect.DeepEqual(event.Payload, want) {
		t.Fatalf("append result = %v", event.Payload)
	}
	rewrite(input)
	rewrite(event.Payload)
	rewrite(s.Log()[0].Payload)
	row, ok := s.Event(0)
	if !ok || !reflect.DeepEqual(row.Payload, want) {
		t.Fatalf("stored row = %+v", row)
	}
	rewrite(row.Payload)
	s.Surface()[0] = 10
	s.DeriveMessages()[0].Content = "changed"
	if !reflect.DeepEqual(s.Log()[0].Payload, want) || s.Surface()[0] != 0 || s.DeriveMessages()[0].Content != "hi" {
		t.Fatal("snapshot mutation changed history")
	}
	for _, seq := range []int{-1, 1} {
		if _, ok := s.Event(seq); ok {
			t.Fatalf("found out-of-bounds row %d", seq)
		}
	}
}

func TestSessionLogValidation(t *testing.T) {
	var feed []int
	s := NewSession("s", func(_ *Session, e SessionEvent) { feed = append(feed, e.Seq) })
	first := appendSessionEvent(t, s, EventUserMessage, nil)
	if first.Payload == nil || len(first.Payload) != 0 {
		t.Fatalf("nil payload normalized to %#v", first.Payload)
	}
	for _, bad := range []any{func() {}, make(chan int), math.NaN(), math.Inf(1), json.Number("1e999")} {
		if _, err := s.Append(EventUserMessage, map[string]any{"bad": bad}); err == nil {
			t.Fatalf("accepted %T (%v)", bad, bad)
		}
	}
	if s.Len() != 1 || !slices.Equal(s.Surface(), []int{0}) || !slices.Equal(feed, []int{0}) {
		t.Fatal("rejected append changed log, surface or feed")
	}
	appendSessionEvent(t, s, "trace", nil)
	last := appendSessionEvent(t, s, EventToolResult, map[string]any{"content": 42})
	if last.Seq != 2 || !slices.Equal(feed, []int{0, 1, 2}) || !slices.Equal(s.DeriveMessages(), []Message{{Role: RoleUser}, {Role: RoleTool}}) {
		t.Fatal("unexpected sequence or projection after rejected events")
	}
}

func TestSessionLogConcurrent(t *testing.T) {
	ctx := NewContext()
	store := NewSessionStore(ctx)
	s, err := store.Create("s1")
	if err != nil {
		t.Fatal(err)
	}
	var feed []int
	_, err = ctx.On(SessionEventTopic, func(args ...any) {
		feed = append(feed, args[1].(SessionEvent).Seq)
	})
	if err != nil {
		t.Fatal(err)
	}
	const workers, rows = 6, 30
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range rows {
				if _, err := store.Create("s1"); !errors.Is(err, ErrSessionExists) {
					t.Errorf("duplicate create: %v", err)
				}
				if got, ok := store.Get("s1"); !ok || got != s {
					t.Error("session disappeared")
				}
				e, err := s.Append(EventUserMessage, map[string]any{"content": "hi"})
				if err != nil {
					t.Error(err)
					return
				}
				e.Payload["content"] = "changed"
				row, ok := s.Event(e.Seq)
				if !ok || row.Payload["content"] != "hi" || s.Len() <= e.Seq || s.Surface()[e.Seq] != e.Seq || s.DeriveMessages()[e.Seq].Content != "hi" {
					t.Errorf("inconsistent row %d", e.Seq)
				}
				s.Log()[e.Seq].Payload["content"] = "changed"
			}
		})
	}
	wg.Wait()
	if len(feed) != workers*rows || s.Len() != len(feed) {
		t.Fatalf("log length %d, feed length %d", s.Len(), len(feed))
	}
	for i, e := range s.Log() {
		if e.Seq != i || feed[i] != i || e.Payload["content"] != "hi" {
			t.Fatalf("row %d = %+v, feed seq = %d", i, e, feed[i])
		}
	}
}

func TestSessionLogSubscriberPanicAllowsLaterNotifications(t *testing.T) {
	var seen []int
	s := NewSession("panic", func(_ *Session, e SessionEvent) {
		seen = append(seen, e.Seq)
		if e.Seq == 0 {
			panic("subscriber failed")
		}
	})
	func() {
		defer func() {
			if got := recover(); got != "subscriber failed" {
				t.Fatalf("subscriber panic = %v", got)
			}
		}()
		appendSessionEvent(t, s, "first", nil)
	}()
	appendSessionEvent(t, s, "next", nil)
	if !slices.Equal(seen, []int{0, 1}) {
		t.Fatalf("notifications after recovery = %v", seen)
	}
}
