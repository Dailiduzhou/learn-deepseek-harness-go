package harness

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestSetupScriptedModel(t *testing.T) {
	var model Model = NewScriptedModel("Hello, reader.", "Second answer.").Stream
	req := ModelRequest{Messages: []Message{{Role: RoleUser, Content: "Hello"}}}
	for _, want := range []string{"Hello, reader.", "Second answer."} {
		chunks, final, err := DrainStream(model(t.Context(), req))
		if err != nil {
			t.Fatal(err)
		}
		if final != (Message{Role: RoleAssistant, Content: want}) {
			t.Fatalf("got %+v, want assistant reply %q", final, want)
		}
		if len(chunks) <= 1 || strings.Join(chunks, "") != final.Content {
			t.Fatalf("unexpected chunks %q for %q", chunks, final.Content)
		}
	}
	_, _, err := DrainStream(model(t.Context(), req))
	if !errors.Is(err, ErrNoScriptedResponse) {
		t.Fatalf("got %v, want ErrNoScriptedResponse", err)
	}
}

func TestSetupChunking(t *testing.T) {
	for _, tc := range []struct {
		text string
		want []string
	}{
		{"你好，世界🌏！", []string{"你好，", "世界🌏", "！"}},
		{"abcd", []string{"ab", "cd"}},
		{"好", []string{"好"}},
		{"", nil},
	} {
		chunks, final, err := DrainStream(NewScriptedModel(tc.text).Stream(t.Context(), ModelRequest{}))
		if err != nil || !slices.Equal(chunks, tc.want) || final != (Message{Role: RoleAssistant, Content: tc.text}) {
			t.Errorf("input %q: got chunks %q, final %+v, error %v; want chunks %q", tc.text, chunks, final, err, tc.want)
		}
	}
}

func TestSetupEarlyBreak(t *testing.T) {
	sm := NewScriptedModel("abcdef", "next")
	for event, err := range sm.Stream(t.Context(), ModelRequest{}) {
		if err != nil || event != (StreamEvent{Kind: StreamEventChunk, Chunk: "ab"}) {
			t.Fatalf("first event %+v, error %v", event, err)
		}
		break
	}
	_, final, err := DrainStream(sm.Stream(t.Context(), ModelRequest{}))
	if err != nil || final.Content != "next" {
		t.Fatalf("after break got %+v, error %v", final, err)
	}
}

func TestSetupCancellation(t *testing.T) {
	sm := NewScriptedModel("abc")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err := DrainStream(sm.Stream(ctx, ModelRequest{}))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	_, final, err := DrainStream(sm.Stream(t.Context(), ModelRequest{}))
	if err != nil || final.Content != "abc" {
		t.Fatalf("canceled call consumed response: got %+v, error %v", final, err)
	}
}

func TestSetupMidStreamCancellation(t *testing.T) {
	for _, text := range []string{"abc", "a"} {
		ctx, cancel := context.WithCancel(t.Context())
		count := 0
		for event, err := range NewScriptedModel(text).Stream(ctx, ModelRequest{}) {
			count++
			switch count {
			case 1:
				cancel()
				if event.Kind != StreamEventChunk || err != nil {
					t.Fatalf("first event %+v, error %v", event, err)
				}
			case 2:
				if event != (StreamEvent{}) || !errors.Is(err, context.Canceled) {
					t.Fatalf("after cancellation got %+v, error %v", event, err)
				}
			}
		}
		cancel()
		if count != 2 {
			t.Fatalf("got %d events, want one chunk and one error", count)
		}
	}
}

func TestSetupConcurrentStreams(t *testing.T) {
	want := []string{"a", "b", "c", "d"}
	sm := NewScriptedModel(want...)
	results := make(chan string, len(want))
	for range want {
		go func() {
			_, final, err := DrainStream(sm.Stream(t.Context(), ModelRequest{}))
			if err != nil {
				t.Error(err)
			}
			results <- final.Content
		}()
	}
	var got []string
	for range want {
		got = append(got, <-results)
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}
