package harness

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"sync"
	"testing"
)

func mountCapability(t *testing.T, ctx *Context, label string, plugin func(*Context) error) *Fiber {
	t.Helper()
	fiber, err := ctx.Plugin(label, plugin)
	if err != nil {
		t.Fatalf("mount %s: %v", label, err)
	}
	t.Cleanup(fiber.Dispose)
	return fiber
}

func mountCapabilities(t *testing.T) (*Context, *Fiber) {
	t.Helper()
	_, ctx, _ := mountPrompt(t)
	mountCapability(t, ctx, "tools", ToolsPlugin)
	return ctx, mountCapability(t, ctx, "capabilities", CapabilityToolsPlugin)
}

func capabilityAgent(ctx *Context, model Model) *Agent {
	return NewAgent(NewSession("s1", nil), model,
		WithTools(MustUse(ctx, ToolsKey).Scope("a1")), WithSystemPrompt(MustUse(ctx, SystemPromptKey)))
}

func readNotes(id string) ToolCall {
	return ToolCall{ID: id, Name: "read", Args: map[string]any{"path": "notes.txt"}}
}

func TestCapabilitiesBackendSwapKeepsSchema(t *testing.T) {
	ctx, _ := mountCapabilities(t)
	model := NewScriptedModelWithResponses(
		ScriptedResponse{ToolCalls: []ToolCall{readNotes("c1")}}, ScriptedResponse{Text: "done"},
		ScriptedResponse{ToolCalls: []ToolCall{readNotes("c2")}}, ScriptedResponse{Text: "done"},
	)
	agent := capabilityAgent(ctx, model.Stream)
	mountFiles := func(text string) *Fiber {
		files := NewMemoryFileSystem(map[string]string{"notes.txt": text})
		return mountCapability(t, ctx, "fs", ProvidePlugin[FileSystem](FileSystemKey, files))
	}
	first := mountFiles("alpha")
	sendTurn(t, agent, "read it")
	first.Dispose()
	mountFiles("beta")
	sendTurn(t, agent, "read it again")

	s := agent.Session()
	names := []any{"read", "write", "shell"}
	checkOfferedTools(t, s, names, names, names, names)
	checkPromptLog(t, s, []string{DefaultIdentity, DefaultIdentity, DefaultIdentity, DefaultIdentity}, nil)
	checkToolResults(t, s, ToolResult{"c1", "read", false, "alpha"}, ToolResult{"c2", "read", false, "beta"})
}

func TestCapabilitiesExclusiveSeamFailsLoudAtMount(t *testing.T) {
	ctx := NewContext()
	provider := ProvidePlugin[ShellExecutor](ShellKey, EchoShellExecutor{})
	mountCapability(t, ctx, "first", provider)
	if _, err := ctx.Plugin("second", provider); !errors.Is(err, ErrServiceAlreadyProvided) || !strings.Contains(err.Error(), "shell") {
		t.Fatalf("duplicate shell mount error = %v", err)
	}
}

func runSandboxedTurn(t *testing.T, inner ShellExecutor, policy string) *Session {
	t.Helper()
	ctx, _ := mountCapabilities(t)
	call := ToolCall{ID: "c1", Name: "shell", Args: map[string]any{"command": "echo hi"}}
	agent := capabilityAgent(ctx, toolScript(call))
	mountCapability(t, ctx, "sandbox", ProvidePlugin[SandboxProvider](SandboxKey, NewArgvRewriteSandbox("read-only")))
	shell := NewSandboxedShellExecutor(inner, MustUse(ctx, SandboxKey), policy)
	mountCapability(t, ctx, "shell", ProvidePlugin[ShellExecutor](ShellKey, shell))
	sendTurn(t, agent, "run it")
	names := []any{"read", "write", "shell"}
	checkOfferedTools(t, agent.Session(), names, names)
	return agent.Session()
}

func TestCapabilitiesSandboxRewritesArgvThroughShell(t *testing.T) {
	s := runSandboxedTurn(t, EchoShellExecutor{}, "read-only")
	checkToolResults(t, s, ToolResult{"c1", "shell", false, "mini-sandbox --policy read-only -- echo hi"})

	argv := []string{"echo", "a b"}
	fenced, err := NewArgvRewriteSandbox("read-only").Confine(argv, "read-only")
	if err != nil || !slices.Equal(fenced, []string{"mini-sandbox", "--policy", "read-only", "--", "echo", "a b"}) {
		t.Fatalf("Confine = %q, %v", fenced, err)
	}
	fenced[4] = "changed"
	if !slices.Equal(argv, []string{"echo", "a b"}) {
		t.Fatalf("caller argv changed to %q", argv)
	}
}

type recordingShell struct {
	calls int
	ctx   context.Context
	argv  []string
}

func (s *recordingShell) Run(ctx context.Context, argv []string) (string, error) {
	s.calls++
	s.ctx, s.argv = ctx, argv
	return "ran", nil
}

func checkCapabilityTurnClosed(t *testing.T, s *Session) {
	t.Helper()
	events := promptEventTypes(s)
	if len(events) < 2 || !slices.Equal(events[len(events)-2:], []string{"step/end", "turn/end"}) {
		t.Fatalf("turn did not close normally: %v", events)
	}
}

func TestCapabilitiesUnknownPolicyFailsClosed(t *testing.T) {
	inner := &recordingShell{}
	s := runSandboxedTurn(t, inner, "network")
	if inner.calls != 0 {
		t.Fatalf("inner shell ran %d times", inner.calls)
	}
	checkToolResults(t, s, ToolResult{"c1", "shell", true, `unknown sandbox policy: "network"`})
	checkCapabilityTurnClosed(t, s)
	if argv, err := NewArgvRewriteSandbox("read-only").Confine([]string{"echo"}, "network"); argv != nil || !errors.Is(err, ErrUnknownSandboxPolicy) {
		t.Fatalf("unknown policy returned %q, %v", argv, err)
	}
}

func TestCapabilitiesMissingProviderIsNormalResult(t *testing.T) {
	ctx, _ := mountCapabilities(t)
	agent := capabilityAgent(ctx, toolScript(readNotes("c1")))
	sendTurn(t, agent, "read it")
	checkToolResults(t, agent.Session(), ToolResult{"c1", "read", true, "no provider mounted under 'fs'"})
	checkCapabilityTurnClosed(t, agent.Session())
}

func TestCapabilitiesLLMAdaptersPluralAndLateBound(t *testing.T) {
	ctx, _ := mountCapabilities(t)
	mountCapability(t, ctx, "llm", LLMPlugin)
	llm := MustUse(ctx, LLMKey)
	agent := capabilityAgent(ctx, llm.Model("main"))
	register := func(name, text string) func() {
		t.Helper()
		undo, err := llm.Register(name, NewScriptedModel(text).Stream)
		if err != nil {
			t.Fatal(err)
		}
		return undo
	}
	drop := register("main", "from the first backend")
	register("spare", "never asked")
	sendTurn(t, agent, "hi")
	drop()
	register("main", "from the second backend")
	drop() // A stale undo cannot remove the replacement.
	sendTurn(t, agent, "hi again")
	want := []Message{
		{RoleUser, "hi"}, {RoleAssistant, "from the first backend"},
		{RoleUser, "hi again"}, {RoleAssistant, "from the second backend"},
	}
	if got := agent.Session().DeriveMessages(); !slices.Equal(got, want) {
		t.Fatalf("messages = %+v, want %+v", got, want)
	}
	if _, err := llm.Register("spare", NewScriptedModel().Stream); !errors.Is(err, ErrLLMAdapterExists) || !strings.Contains(err.Error(), "spare") {
		t.Fatalf("duplicate adapter error = %v", err)
	}
	missing := llm.Model("missing")
	count := 0
	for event, err := range missing(t.Context(), ModelRequest{}) {
		count++
		if event != (StreamEvent{}) || !errors.Is(err, ErrLLMAdapterNotFound) || !strings.Contains(err.Error(), "missing") {
			t.Fatalf("missing adapter yielded %+v, %v", event, err)
		}
	}
	if count != 1 {
		t.Fatalf("missing adapter yielded %d events", count)
	}
	if err := capabilityAgent(ctx, missing).Send(t.Context(), "hi"); !errors.Is(err, ErrLLMAdapterNotFound) {
		t.Fatalf("missing adapter Send error = %v", err)
	}
}

func TestCapabilitiesWriteAndSplitCommandLine(t *testing.T) {
	ctx, fiber := mountCapabilities(t)
	mountCapability(t, ctx, "fs", ProvidePlugin[FileSystem](FileSystemKey, NewMemoryFileSystem(nil)))
	tools := MustUse(ctx, ToolsKey).Scope("a1")
	write := ToolCall{ID: "c1", Name: "write", Args: map[string]any{"path": "notes.txt", "text": "new content"}}
	read := readNotes("c2")
	shell := ToolCall{ID: "c3", Name: "shell", Args: map[string]any{"command": `echo "hello world" 'a b'`}}
	if !tools.IsSafe(read) || tools.IsSafe(write) || tools.IsSafe(shell) {
		t.Fatal("only read should allow concurrent execution")
	}
	agent := capabilityAgent(ctx, toolScript(write, read))
	sendTurn(t, agent, "save and read")
	checkToolResults(t, agent.Session(), ToolResult{"c1", "write", false, "wrote notes.txt"}, ToolResult{"c2", "read", false, "new content"})

	inner := &recordingShell{}
	executor := NewSandboxedShellExecutor(inner, NewArgvRewriteSandbox("local"), "local")
	mountCapability(t, ctx, "shell", ProvidePlugin[ShellExecutor](ShellKey, executor))
	runCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if got := tools.Execute(runCtx, shell); got != (ToolResult{"c3", "shell", false, "ran"}) {
		t.Fatalf("shell result = %+v", got)
	}
	want := []string{"mini-sandbox", "--policy", "local", "--", "echo", "hello world", "a b"}
	if inner.ctx != runCtx || !slices.Equal(inner.argv, want) {
		t.Fatalf("shell received context %v, argv %q", inner.ctx, inner.argv)
	}
	shell.Args["command"] = "echo 'unclosed"
	if got := tools.Execute(runCtx, shell); !got.IsError || inner.calls != 1 {
		t.Fatalf("malformed command result = %+v, shell calls = %d", got, inner.calls)
	}
	fiber.Dispose()
	if got := tools.Schemas(); len(got) != 0 {
		t.Fatalf("tools after unmount = %+v", got)
	}
}

func TestCapabilitiesSplitCommandLine(t *testing.T) {
	for _, tc := range []struct {
		cmd  string
		want []string
	}{
		{" \t\n", nil},
		{`echo "hello world" 'a b'`, []string{"echo", "hello world", "a b"}},
		{`echo '' "" ab' c'"d"`, []string{"echo", "", "", "ab cd"}},
		{`a\ b c\\d \"hi\" '\literal'`, []string{"a b", `c\d`, `"hi"`, `\literal`}},
		{`"a\"b" "c\d" "e\\f"`, []string{`a"b`, `c\d`, `e\f`}},
		{"echo\t你好\n'one\ntwo' ", []string{"echo", "你好", "one\ntwo"}},
		{"echo one\\\ntwo", []string{"echo", "onetwo"}},
	} {
		if got, err := SplitCommandLine(tc.cmd); err != nil || !slices.Equal(got, tc.want) {
			t.Errorf("SplitCommandLine(%q) = %q, %v, want %q", tc.cmd, got, err, tc.want)
		}
	}
	for _, cmd := range []string{`echo 'x`, `echo "x`, `echo x\`} {
		if got, err := SplitCommandLine(cmd); err == nil || got != nil {
			t.Errorf("SplitCommandLine(%q) = %q, %v, want nil and an error", cmd, got, err)
		}
	}
}

func TestCapabilitiesToolsMountRollback(t *testing.T) {
	ctx := NewContext()
	if _, err := ctx.Plugin("capabilities", CapabilityToolsPlugin); err == nil {
		t.Fatal("mounted without the tools service")
	}
	mountCapability(t, ctx, "tools", ToolsPlugin)
	tools := MustUse(ctx, ToolsKey)
	registerTool(t, tools, constantTool("shell", "original"))
	if _, err := ctx.Plugin("capabilities", CapabilityToolsPlugin); !errors.Is(err, ErrToolExists) {
		t.Fatalf("conflicting tool error = %v", err)
	}
	if got := tools.Schemas(""); len(got) != 1 || got[0].Name != "shell" || got[0].Description != "original" {
		t.Fatalf("tools after failed mount = %+v", got)
	}
}

func TestCapabilitiesMemoryFileSystem(t *testing.T) {
	input := map[string]string{"notes.txt": "original"}
	files := NewMemoryFileSystem(input)
	input["notes.txt"] = "changed"
	if got, err := files.Read("notes.txt"); err != nil || got != "original" {
		t.Fatalf("read after input mutation = %q, %v", got, err)
	}
	if _, err := files.Read("absent"); !errors.Is(err, ErrFileNotFound) || !errors.Is(err, fs.ErrNotExist) || !strings.Contains(err.Error(), "absent") {
		t.Fatalf("missing file error = %v", err)
	}
}

func TestCapabilitiesConcurrentProviders(t *testing.T) {
	files := NewMemoryFileSystem(nil)
	llm := NewLLMRuntime()
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			name := fmt.Sprintf("worker-%d", i)
			model := llm.Model(name)
			for j := range 20 {
				text := fmt.Sprintf("%s-%d", name, j)
				if err := files.Write(name, text); err != nil {
					t.Error(err)
					return
				}
				if got, err := files.Read(name); err != nil || got != text {
					t.Errorf("Read(%q) = %q, %v, want %q", name, got, err, text)
					return
				}
				drop, err := llm.Register(name, NewScriptedModel(text).Stream)
				if err != nil {
					t.Error(err)
					return
				}
				// The call selects its adapter even if iteration starts after removal.
				stream := model(t.Context(), ModelRequest{})
				drop()
				if _, final, err := DrainStream(stream); err != nil || final.Content != text {
					t.Errorf("Model(%q) = %q, %v, want %q", name, final.Content, err, text)
					return
				}
			}
		})
	}
	wg.Wait()
}
