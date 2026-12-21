package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"os"
	"strings"
	"time"

	harness "learn-deepseek-harness-go"
)

func loadEnv(path string) error {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		key = strings.TrimSpace(key)
		if !ok || key == "" {
			continue
		}
		if _, set := os.LookupEnv(key); set {
			continue
		}
		value = strings.TrimSpace(value)
		if len(value) >= 2 && (value[0] == '"' || value[0] == '\'') && value[0] == value[len(value)-1] {
			value = value[1 : len(value)-1]
		}
		if err := os.Setenv(key, value); err != nil {
			return err
		}
	}
	return scanner.Err()
}

type provider struct {
	name, key, baseURL, model string
}

func selectProvider() (provider, bool) {
	for _, p := range []provider{
		{name: "DEEPSEEK", baseURL: "https://api.deepseek.com/v1", model: "deepseek-chat"},
		{name: "OPENAI", baseURL: "https://api.openai.com/v1", model: "gpt-4o-mini"},
		{name: "ANTHROPIC", baseURL: "https://api.anthropic.com", model: "claude-sonnet-4-20250514"},
	} {
		p.key = strings.TrimSpace(os.Getenv(p.name + "_API_KEY"))
		if p.key == "" {
			continue
		}
		if base := strings.TrimSpace(os.Getenv(p.name + "_BASE_URL")); base != "" {
			p.baseURL = strings.TrimRight(base, "/")
		}
		if model := strings.TrimSpace(os.Getenv(p.name + "_MODEL")); model != "" {
			p.model = model
		}
		return p, true
	}
	return provider{}, false
}

func (p provider) request(ctx context.Context, messages []harness.Message) (*http.Request, error) {
	wire := make([]map[string]string, 0, len(messages))
	for _, message := range messages {
		role := "user"
		if message.Role == harness.RoleAssistant {
			role = "assistant"
		}
		wire = append(wire, map[string]string{"role": role, "content": message.Content})
	}
	body, err := json.Marshal(map[string]any{
		"model": p.model, "messages": wire, "stream": true, "max_tokens": 300,
	})
	if err != nil {
		return nil, err
	}
	path := "/chat/completions"
	if p.name == "ANTHROPIC" {
		path = "/v1/messages"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	if p.name == "ANTHROPIC" {
		req.Header.Set("x-api-key", p.key)
		req.Header.Set("anthropic-version", "2023-06-01")
	} else {
		req.Header.Set("Authorization", "Bearer "+p.key)
	}
	return req, nil
}

// decodeData extracts a text delta or an explicit end marker from an SSE payload.
func (p provider) decodeData(data string) (text string, done bool, err error) {
	if p.name != "ANTHROPIC" && data == "[DONE]" {
		return "", true, nil
	}
	var event struct {
		Type    string
		Error   *struct{ Message string }
		Choices []struct{ Delta struct{ Content string } }
		Delta   struct{ Type, Text string }
	}
	if err := json.Unmarshal([]byte(data), &event); err != nil {
		return "", false, fmt.Errorf("invalid stream data: %w", err)
	}
	if event.Error != nil {
		return "", false, fmt.Errorf("%s stream error: %s", p.name, event.Error.Message)
	}
	if p.name == "ANTHROPIC" {
		switch event.Type {
		case "message_stop":
			return "", true, nil
		case "content_block_delta":
			if event.Delta.Type == "text_delta" {
				return event.Delta.Text, false, nil
			}
		}
	} else if len(event.Choices) > 0 {
		return event.Choices[0].Delta.Content, false, nil
	}
	return "", false, nil
}

type liveModel struct {
	provider
	client *http.Client
}

func (m liveModel) stream(ctx context.Context, input harness.ModelRequest) iter.Seq2[harness.StreamEvent, error] {
	return func(yield func(harness.StreamEvent, error) bool) {
		req, err := m.request(ctx, input.Messages)
		if err != nil {
			yield(harness.StreamEvent{}, err)
			return
		}
		resp, err := m.client.Do(req)
		if err != nil {
			yield(harness.StreamEvent{}, err)
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			yield(harness.StreamEvent{}, fmt.Errorf("%s: %s", m.name, resp.Status))
			return
		}

		var answer strings.Builder
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(nil, 1024*1024)
		for scanner.Scan() {
			data, ok := strings.CutPrefix(scanner.Text(), "data:")
			if !ok {
				continue
			}
			piece, done, err := m.decodeData(strings.TrimSpace(data))
			if err != nil {
				yield(harness.StreamEvent{}, err)
				return
			}
			if done {
				final := harness.Message{Role: harness.RoleAssistant, Content: answer.String()}
				yield(harness.StreamEvent{Kind: harness.StreamEventMessage, Message: &final}, nil)
				return
			}
			if piece != "" {
				answer.WriteString(piece)
				if !yield(harness.StreamEvent{Kind: harness.StreamEventChunk, Chunk: piece}, nil) {
					return
				}
			}
		}
		// A disconnected stream must leave its chunks log-only.
		err = scanner.Err()
		if err == nil {
			err = io.ErrUnexpectedEOF
		}
		yield(harness.StreamEvent{}, err)
	}
}

func printStory(out io.Writer, session *harness.Session) {
	fmt.Fprintln(out, "\nthe log tells the whole story:")
	log := session.Log()
	for i := 0; i < len(log); {
		event := log[i]
		if event.Type == harness.EventAssistantChunk {
			j := i + 1
			for j < len(log) && log[j].Type == harness.EventAssistantChunk {
				j++
			}
			fmt.Fprintf(out, "  %3d-%-3d assistant/chunk x %d\n", event.Seq, log[j-1].Seq, j-i)
			i = j
			continue
		}
		fmt.Fprintf(out, "  %3d     %s", event.Seq, event.Type)
		if event.Type == harness.EventRequestHeader {
			fmt.Fprintf(out, "  (sent %v derived messages)", event.Payload["messages"])
		}
		fmt.Fprintln(out)
		i++
	}
}

func run(out io.Writer, client *http.Client) error {
	p, ok := selectProvider()
	if !ok {
		fmt.Fprintln(out, "未配置 API 密钥，跳过演示。请将 .env.example 复制为 .env，填写任意一个 API 密钥后重试。")
		return nil
	}
	ctx := harness.NewContext()
	sessions, err := ctx.Plugin("sessions", harness.SessionLogPlugin)
	if err != nil {
		return err
	}
	defer sessions.Dispose()
	agents, err := ctx.Plugin("agents", harness.AgentLoopPlugin)
	if err != nil {
		return err
	}
	defer agents.Dispose()
	session, err := harness.MustUse(ctx, harness.SessionsKey).Create("live")
	if err != nil {
		return err
	}
	model := liveModel{provider: p, client: client}
	agent, err := harness.MustUse(ctx, harness.AgentsKey).Create("a1", session, model.stream)
	if err != nil {
		return err
	}
	off, err := ctx.On(harness.SessionEventTopic, func(args ...any) {
		event := args[1].(harness.SessionEvent)
		if event.Type == harness.EventAssistantChunk {
			fmt.Fprint(out, event.Payload["text"])
		}
	})
	if err != nil {
		return err
	}
	defer off()

	turn := func(prompt string) error {
		fmt.Fprintf(out, "\nuser: %s\nassistant: ", prompt)
		requestCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		err := agent.Send(requestCtx, prompt)
		fmt.Fprintln(out)
		return err
	}
	if err := turn("Greet me in one short sentence."); err != nil {
		return err
	}
	if err := turn("Now give the same greeting in exactly three words."); err != nil {
		return err
	}
	_, err = session.AppendWithOp(harness.EventUserMessage, map[string]any{
		"content": "Summary of the conversation so far: you greeted me twice.",
	}, harness.ReplaceSurfaceOp(0, session.Len()))
	if err != nil {
		return err
	}
	// 思考模型在此轮可能将 max_tokens(300) 全部消耗在 reasoning_content 中，
	// 而 decodeData 只读取正文 delta.content 且未检查 finish_reason，收到 [DONE] 后会写入空的 assistant/message 并正常结束。
	if err := turn("Based only on what you can see: how many times have you greeted me?"); err != nil {
		return err
	}
	printStory(out, session)
	return nil
}

func main() {
	if err := loadEnv(".env"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := run(os.Stdout, http.DefaultClient); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
