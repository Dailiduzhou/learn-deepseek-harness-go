package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"learn-deepseek-harness-go"
)

func TestLoadEnv(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")
	if err := loadEnv(path); err != nil {
		t.Fatalf("absent .env: %v", err)
	}
	t.Setenv("DEMO_KEEP", "original")
	t.Setenv("DEMO_EMPTY", "")
	t.Setenv("DEMO_NEW", "")
	if err := os.Unsetenv("DEMO_NEW"); err != nil {
		t.Fatal(err)
	}
	content := "  # comment\n\nDEMO_KEEP=changed\nDEMO_EMPTY=changed\n DEMO_NEW = \"a=b\" \n"
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	if err := loadEnv(path); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("DEMO_KEEP") != "original" || os.Getenv("DEMO_EMPTY") != "" || os.Getenv("DEMO_NEW") != "a=b" {
		t.Fatal("expected existing values to be preserved and new values parsed")
	}
}

func clearProviders(t *testing.T) {
	t.Helper()
	for _, name := range []string{"DEEPSEEK", "OPENAI", "ANTHROPIC"} {
		for _, suffix := range []string{"_API_KEY", "_BASE_URL", "_MODEL"} {
			t.Setenv(name+suffix, "")
		}
	}
}

func TestProviderPriority(t *testing.T) {
	clearProviders(t)
	var out strings.Builder
	if err := run(&out, http.DefaultClient); err != nil || !strings.Contains(out.String(), ".env") {
		t.Fatalf("no-key run: output = %q, err = %v", out.String(), err)
	}
	for _, want := range []provider{
		{"ANTHROPIC", "a", "https://api.anthropic.com", "claude-sonnet-4-20250514"},
		{"OPENAI", "o", "https://api.openai.com/v1", "gpt-4o-mini"},
		{"DEEPSEEK", "d", "https://api.deepseek.com/v1", "deepseek-chat"},
	} {
		t.Setenv(want.name+"_API_KEY", want.key)
		if got, ok := selectProvider(); !ok || got != want {
			t.Fatalf("selected provider = %+v, want %+v", got, want)
		}
	}
}

const (
	openFirst = `: keep-alive

data: {"choices":[{"delta":{"role":"assistant"}}]}

data: {"choices":[{"delta":{"content":"你"}}]}

`
	openRest = `data: {"choices":[{"delta":{"content":"好"}}]}

data: {"choices":[{"delta":{},"finish_reason":"stop"}]}

data: [DONE]

`
	anthropicFirst = `event: message_start
data: {"type":"message_start"}

event: content_block_delta
data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"你"}}

`
	anthropicRest = `event: ping
data: {"type":"ping"}

event: content_block_delta
data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"好"}}

event: message_stop
data: {"type":"message_stop"}

`
)

type chatRequest struct {
	Model     string
	Stream    bool
	MaxTokens int `json:"max_tokens"`
	Messages  []harness.Message
}

// Run the handlers and HTTP client over Go's in-memory test network so tests
// pass reliably even inside restricted sandboxes without loopback TCP access.
func newDemoServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	server := httptest.NewTestServer(t, handler)
	server.Client() // Initialize the in-memory server and its URL.
	return server
}

func TestProviderStreaming(t *testing.T) {
	for _, tc := range []struct {
		name, path, first, rest string
	}{
		{"DEEPSEEK", "/chat/completions", openFirst, openRest},
		{"OPENAI", "/chat/completions", openFirst, openRest},
		{"ANTHROPIC", "/v1/messages", anthropicFirst, anthropicRest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clearProviders(t)
			firstChunk := make(chan struct{})
			server := newDemoServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != tc.path ||
					r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Accept") != "text/event-stream" {
					t.Errorf("unexpected request: %s %s %v", r.Method, r.URL.Path, r.Header)
				}
				if tc.name == "ANTHROPIC" {
					if r.Header.Get("x-api-key") != "test-key" || r.Header.Get("anthropic-version") != "2023-06-01" {
						t.Error("missing Anthropic authentication or version header")
					}
				} else if r.Header.Get("Authorization") != "Bearer test-key" {
					t.Error("missing bearer authentication")
				}
				var req chatRequest
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error(err)
					return
				}
				want := []harness.Message{{Role: harness.RoleUser, Content: "hi"}}
				if req.Model != "test-model" || !req.Stream || req.MaxTokens != 300 || !slices.Equal(req.Messages, want) {
					t.Errorf("request body = %+v", req)
				}
				w.Header().Set("Content-Type", "text/event-stream")
				io.WriteString(w, tc.first)
				w.(http.Flusher).Flush()
				// The server withholds the rest until the first chunk reaches the log.
				select {
				case <-firstChunk:
					io.WriteString(w, tc.rest)
				case <-r.Context().Done():
					t.Error("stream ended before the first chunk reached the log")
				}
			}))
			t.Setenv(tc.name+"_API_KEY", "test-key")
			t.Setenv(tc.name+"_BASE_URL", server.URL+"/")
			t.Setenv(tc.name+"_MODEL", "test-model")
			p, ok := selectProvider()
			if !ok || p.baseURL != server.URL {
				t.Fatal("local provider configuration was ignored")
			}
			var chunks []string
			session := harness.NewSession("live", func(_ *harness.Session, e harness.SessionEvent) {
				if e.Type == harness.EventAssistantChunk {
					chunks = append(chunks, e.Payload["text"].(string))
					if len(chunks) == 1 {
						close(firstChunk)
					}
				}
			})
			model := liveModel{provider: p, client: server.Client()}
			agent := harness.NewAgent(session, model.stream)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := agent.Send(ctx, "hi"); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(chunks, []string{"你", "好"}) {
				t.Fatalf("chunks = %q", chunks)
			}
			want := []harness.Message{{Role: harness.RoleUser, Content: "hi"}, {Role: harness.RoleAssistant, Content: "你好"}}
			if got := session.DeriveMessages(); !slices.Equal(got, want) {
				t.Fatalf("derived messages = %v, want %v", got, want)
			}
		})
	}
}

func TestStreamFailure(t *testing.T) {
	for _, tc := range []struct {
		name, provider, body string
		status               int
	}{
		{"truncated", "OPENAI", openFirst, 200},
		{"malformed", "DEEPSEEK", openFirst + "data: {\n\n", 200},
		{"provider error", "ANTHROPIC", anthropicFirst + "data: {\"type\":\"error\",\"error\":{\"message\":\"overloaded\"}}\n\n", 200},
		{"http error", "ANTHROPIC", "unavailable", 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := newDemoServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			}))
			p := provider{name: tc.provider, baseURL: server.URL}
			s := harness.NewSession("live", nil)
			model := liveModel{provider: p, client: server.Client()}
			agent := harness.NewAgent(s, model.stream)
			err := agent.Send(t.Context(), "hi")
			if err == nil || agent.Status() != harness.AgentStatusIdle {
				t.Fatalf("failed stream: err = %v, status = %q", err, agent.Status())
			}
			if tc.name == "truncated" && !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("truncated stream error = %v", err)
			}
			last, _ := s.Event(s.Len() - 1)
			want := harness.EventAssistantChunk
			if tc.status != http.StatusOK {
				want = harness.EventRequestHeader
			}
			if last.Type != want || len(s.DeriveMessages()) != 1 {
				t.Fatalf("unexpected partial log: %+v", s.Log())
			}
		})
	}
}

func TestDemoTurns(t *testing.T) {
	clearProviders(t)
	var calls atomic.Int32
	server := newDemoServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req chatRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		switch calls.Add(1) {
		case 1:
			if len(req.Messages) != 1 || req.Messages[0].Content != "Greet me in one short sentence." {
				t.Errorf("first request = %v", req.Messages)
			}
		case 2:
			if len(req.Messages) != 3 || req.Messages[1].Role != harness.RoleAssistant ||
				req.Messages[1].Content != "你好" || req.Messages[2].Content != "Now give the same greeting in exactly three words." {
				t.Errorf("second request = %v", req.Messages)
			}
		case 3:
			want := []harness.Message{
				{Role: harness.RoleUser, Content: "Summary of the conversation so far: you greeted me twice."},
				{Role: harness.RoleUser, Content: "Based only on what you can see: how many times have you greeted me?"},
			}
			if !slices.Equal(req.Messages, want) {
				t.Errorf("compacted request = %v, want %v", req.Messages, want)
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, openFirst+openRest)
	}))
	t.Setenv("DEEPSEEK_API_KEY", "test-key")
	t.Setenv("DEEPSEEK_BASE_URL", server.URL)
	var out strings.Builder
	if err := run(&out, server.Client()); err != nil {
		t.Fatal(err)
	}
	story := out.String()
	if calls.Load() != 3 || strings.Count(story, "assistant: 你好") != 3 || strings.Count(story, "assistant/chunk x 2") != 3 {
		t.Fatalf("unexpected demo output: %s", story)
	}
	for _, count := range []int{1, 3, 2} {
		if !strings.Contains(story, fmt.Sprintf("request/header  (sent %d derived messages)", count)) {
			t.Fatalf("missing header count %d in story: %s", count, story)
		}
	}
}
