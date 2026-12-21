package harness

import (
	"errors"
	"reflect"
	"slices"
	"testing"
)

func compactionSession(t *testing.T, onEvent func(*Session, SessionEvent)) *Session {
	t.Helper()
	s := NewSession("original", onEvent)
	model := NewScriptedModel("Hello, reader.", "Now this.")
	exchange := func(prompt string) {
		t.Helper()
		appendSessionEvent(t, s, EventUserMessage, map[string]any{"content": prompt})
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
	}
	exchange("hi")
	appendSessionEvent(t, s, EventToolResult, map[string]any{"content": "42"})
	exchange("and now?")
	if got := s.Surface(); !slices.Equal(got, []int{0, 4, 5, 6, 10}) {
		t.Fatalf("initial surface = %v", got)
	}
	return s
}

const firstSummary = "Summary: greeted, tool said 42."

func compactSession(t *testing.T, s *Session, content string, op *SurfaceOp) SessionEvent {
	t.Helper()
	event, err := s.AppendWithOp(EventUserMessage, map[string]any{"content": content}, op)
	if err != nil {
		t.Fatal(err)
	}
	return event
}

func TestCompactionReplay(t *testing.T) {
	var feed []SessionEvent
	s := compactionSession(t, func(s *Session, e SessionEvent) {
		feed = append(feed, e)
		if e.Seq == 11 && !slices.Equal(s.Surface(), []int{11, 6, 10}) {
			t.Error("listener saw uncommitted surface")
		}
	})
	before := s.Log()
	op := ReplaceSurfaceOp(0, 6)
	summary := compactSession(t, s, firstSummary, op)
	wantOp := SurfaceOp{Op: SurfaceOpReplace, Start: 0, End: 6}
	if summary.Seq != 11 || summary.SurfaceOp == nil || *summary.SurfaceOp != wantOp {
		t.Fatalf("summary seq = %d, op = %+v", summary.Seq, summary.SurfaceOp)
	}
	if got := s.Surface(); !slices.Equal(got, []int{summary.Seq, 6, 10}) {
		t.Fatalf("compacted surface = %v", got)
	}
	want := []Message{
		{Role: RoleUser, Content: firstSummary},
		{Role: RoleUser, Content: "and now?"},
		{Role: RoleAssistant, Content: "Now this."},
	}
	if got := s.DeriveMessages(); !slices.Equal(got, want) {
		t.Fatalf("compacted messages = %v", got)
	}

	op.Start = 1
	summary.SurfaceOp.End = 99
	log := s.Log()
	if len(log) != len(before)+1 || !reflect.DeepEqual(log[:len(before)], before) {
		t.Fatal("compaction did not preserve the original log")
	}
	if log[0].Payload["content"] != "hi" || log[1].Type != EventAssistantChunk {
		t.Fatal("original prompt or chunk missing")
	}
	if !reflect.DeepEqual(feed, log) {
		t.Fatal("listener events differ from committed log")
	}
	replayed := NewSession("replayed", nil)
	for i, e := range log {
		if e.Seq != i {
			t.Fatalf("log[%d].Seq = %d", i, e.Seq)
		}
		expected := &SurfaceOp{Op: SurfaceOpAppend}
		switch {
		case e.Type == EventAssistantChunk:
			expected = nil
		case i == summary.Seq:
			expected = &wantOp
		}
		if !reflect.DeepEqual(e.SurfaceOp, expected) {
			t.Fatalf("log[%d].SurfaceOp = %+v, want %+v", i, e.SurfaceOp, expected)
		}
		if _, err := replayed.AppendWithOp(e.Type, e.Payload, e.SurfaceOp); err != nil {
			t.Fatalf("replay row %d: %v", i, err)
		}
	}
	if !slices.Equal(replayed.Surface(), s.Surface()) || !slices.Equal(replayed.DeriveMessages(), s.DeriveMessages()) {
		t.Fatalf("replayed surface = %v, messages = %v", replayed.Surface(), replayed.DeriveMessages())
	}
	log[summary.Seq].SurfaceOp.Start = 2
	feed[summary.Seq].SurfaceOp.End = 3
	if stored, ok := s.Event(summary.Seq); !ok || !reflect.DeepEqual(stored.SurfaceOp, &wantOp) {
		t.Fatal("snapshot mutation changed the stored operation")
	}
}

func TestCompactionInvalidOps(t *testing.T) {
	calls := 0
	s := compactionSession(t, func(*Session, SessionEvent) { calls++ })
	compactSession(t, s, firstSummary, ReplaceSurfaceOp(0, 6))
	log, surface, notified := s.Log(), s.Surface(), calls
	for _, tc := range []struct {
		name string
		kind string
		op   *SurfaceOp
	}{
		{"already replaced", EventUserMessage, ReplaceSurfaceOp(1, 5)},
		{"append chunk", EventAssistantChunk, AppendSurfaceOp()},
		{"replace with chunk", EventAssistantChunk, ReplaceSurfaceOp(6, 7)},
		{"empty range", EventUserMessage, ReplaceSurfaceOp(6, 6)},
		{"reversed range", EventUserMessage, ReplaceSurfaceOp(7, 6)},
		{"delete", EventUserMessage, &SurfaceOp{Op: "delete", Start: 0, End: 99}},
		{"prepend", EventUserMessage, &SurfaceOp{Op: "prepend"}},
		{"empty name", EventUserMessage, &SurfaceOp{}},
		{"non-contiguous", EventUserMessage, ReplaceSurfaceOp(10, 12)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event, err := s.AppendWithOp(tc.kind, nil, tc.op)
			if !errors.Is(err, ErrInvalidSurfaceOp) || !reflect.DeepEqual(event, SessionEvent{}) {
				t.Errorf("event = %+v, err = %v", event, err)
			}
			if !reflect.DeepEqual(s.Log(), log) || !slices.Equal(s.Surface(), surface) || calls != notified {
				t.Fatal("rejected operation changed the log, surface, or notification count")
			}
		})
	}
}

func TestCompactionComposes(t *testing.T) {
	s := compactionSession(t, nil)
	compactSession(t, s, firstSummary, ReplaceSurfaceOp(0, 6))
	const content = "Summary: whole conversation so far."
	summary2 := compactSession(t, s, content, ReplaceSurfaceOp(0, s.Len()))
	if got := s.Surface(); !slices.Equal(got, []int{summary2.Seq}) {
		t.Fatalf("surface = %v", got)
	}
	if got := s.DeriveMessages(); !slices.Equal(got, []Message{{Role: RoleUser, Content: content}}) {
		t.Fatalf("messages = %v", got)
	}
	if s.Log()[0].Payload["content"] != "hi" {
		t.Fatal("lost original prompt")
	}
}
