package harness

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"iter"
	"maps"
	"strings"
	"sync"
	"unicode"
)

const SandboxArgvMarker = "mini-sandbox"

var (
	FileSystemKey = NewServiceKey[FileSystem]("fs")
	ShellKey      = NewServiceKey[ShellExecutor]("shell")
	SandboxKey    = NewServiceKey[SandboxProvider]("sandbox")
	LLMKey        = NewServiceKey[*LLMRuntime]("llm")

	ErrFileNotFound         = fmt.Errorf("file not found: %w", fs.ErrNotExist)
	ErrUnknownSandboxPolicy = errors.New("unknown sandbox policy")
	ErrLLMAdapterExists     = errors.New("llm adapter already registered")
	ErrLLMAdapterNotFound   = errors.New("no llm adapter registered")
)

// ProvidePlugin mounts one implementation for the lifetime of the plugin fiber.
func ProvidePlugin[T any](key ServiceKey[T], impl T) func(*Context) error {
	return func(ctx *Context) error {
		_, err := Provide(ctx, key, impl)
		return err
	}
}

type FileSystem interface {
	Read(path string) (string, error)
	Write(path, text string) error
}

type MemoryFileSystem struct {
	mu    sync.RWMutex
	files map[string]string
}

func NewMemoryFileSystem(files map[string]string) *MemoryFileSystem {
	return &MemoryFileSystem{files: maps.Clone(files)}
}

func (m *MemoryFileSystem) Read(path string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	text, ok := m.files[path]
	if !ok {
		return "", fmt.Errorf("%w: %q", ErrFileNotFound, path)
	}
	return text, nil
}

func (m *MemoryFileSystem) Write(path, text string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.files == nil {
		m.files = make(map[string]string)
	}
	m.files[path] = text
	return nil
}

type ShellExecutor interface {
	Run(ctx context.Context, argv []string) (string, error)
}

// EchoShellExecutor displays the arguments without running a process.
type EchoShellExecutor struct{}

func (EchoShellExecutor) Run(_ context.Context, argv []string) (string, error) {
	return strings.Join(argv, " "), nil
}

// SplitCommandLine handles shell quoting and escapes without expansion or execution.
func SplitCommandLine(cmd string) ([]string, error) {
	var argv []string
	var word strings.Builder
	var quote rune
	var escaped, started bool // Empty quotes also start an argument.
	for _, r := range cmd {
		switch {
		case escaped:
			escaped = false
			if r == '\n' {
				continue
			}
			if quote == '"' && !strings.ContainsRune("\\\"$`", r) {
				word.WriteRune('\\')
			}
			word.WriteRune(r)
			started = true
		case r == '\\' && quote != '\'':
			escaped = true
		case quote != 0:
			if r == quote {
				quote = 0
			} else {
				word.WriteRune(r)
			}
		case r == '\'' || r == '"':
			quote, started = r, true
		case unicode.IsSpace(r):
			if started {
				argv = append(argv, word.String())
				word.Reset()
				started = false
			}
		default:
			word.WriteRune(r)
			started = true
		}
	}
	if escaped {
		return nil, errors.New("trailing backslash in command")
	}
	if quote != 0 {
		return nil, errors.New("unclosed quote in command")
	}
	if started {
		argv = append(argv, word.String())
	}
	return argv, nil
}

// SandboxProvider is consumed by providers such as SandboxedShellExecutor.
type SandboxProvider interface {
	Confine(argv []string, policy string) ([]string, error)
}

// ArgvRewriteSandbox demonstrates policy selection without enforcing OS isolation.
type ArgvRewriteSandbox struct {
	policies map[string]struct{}
}

func NewArgvRewriteSandbox(policies ...string) *ArgvRewriteSandbox {
	allowed := make(map[string]struct{}, len(policies))
	for _, policy := range policies {
		allowed[policy] = struct{}{}
	}
	return &ArgvRewriteSandbox{policies: allowed}
}

func (s *ArgvRewriteSandbox) Confine(argv []string, policy string) ([]string, error) {
	if _, ok := s.policies[policy]; !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownSandboxPolicy, policy)
	}
	return append([]string{SandboxArgvMarker, "--policy", policy, "--"}, argv...), nil
}

type SandboxedShellExecutor struct {
	inner   ShellExecutor
	sandbox SandboxProvider
	policy  string
}

func NewSandboxedShellExecutor(inner ShellExecutor, sandbox SandboxProvider, policy string) *SandboxedShellExecutor {
	return &SandboxedShellExecutor{inner: inner, sandbox: sandbox, policy: policy}
}

func (s *SandboxedShellExecutor) Run(ctx context.Context, argv []string) (string, error) {
	fenced, err := s.sandbox.Confine(argv, s.policy)
	if err != nil {
		return "", err
	}
	return s.inner.Run(ctx, fenced)
}

type LLMRuntime struct {
	mu       sync.RWMutex
	adapters map[string]*Model // Each registration has its own identity.
}

func NewLLMRuntime() *LLMRuntime {
	return &LLMRuntime{adapters: make(map[string]*Model)}
}

func (r *LLMRuntime) Register(name string, adapter Model) (func(), error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.adapters[name]; ok {
		return nil, fmt.Errorf("%w: %q", ErrLLMAdapterExists, name)
	}
	r.adapters[name] = &adapter
	return sync.OnceFunc(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.adapters[name] == &adapter {
			delete(r.adapters, name)
		}
	}), nil
}

// Model resolves the adapter once per call. An in-flight stream keeps its adapter.
func (r *LLMRuntime) Model(name string) Model {
	return func(ctx context.Context, req ModelRequest) iter.Seq2[StreamEvent, error] {
		r.mu.RLock()
		adapter := r.adapters[name]
		r.mu.RUnlock()
		if adapter == nil || *adapter == nil {
			return func(yield func(StreamEvent, error) bool) {
				yield(StreamEvent{}, fmt.Errorf("%w: %q", ErrLLMAdapterNotFound, name))
			}
		}
		return (*adapter)(ctx, req)
	}
}

func LLMPlugin(ctx *Context) error {
	_, err := Provide(ctx, LLMKey, NewLLMRuntime())
	return err
}

// CapabilityToolsPlugin keeps schemas stable and resolves providers at execution.
func CapabilityToolsPlugin(ctx *Context) error {
	tools, ok := Use(ctx, ToolsKey)
	if !ok {
		return errors.New("capability tools require the tools service")
	}

	read := ToolDefinition{
		Name:              "read",
		Description:       "Read one file through the fs seam.",
		Params:            map[string]string{"path": "the file's path"},
		IsConcurrencySafe: true,
		Execute: func(_ context.Context, args map[string]any) (string, error) {
			files, ok := Use(ctx, FileSystemKey)
			if !ok {
				return "", errors.New("no provider mounted under 'fs'")
			}
			path, ok := args["path"].(string)
			if !ok {
				return "", errors.New("path must be a string")
			}
			return files.Read(path)
		},
	}
	write := ToolDefinition{
		Name:        "write",
		Description: "Create or replace one file through the fs seam.",
		Params:      map[string]string{"path": "the file's path", "text": "the file's new content"},
		Execute: func(_ context.Context, args map[string]any) (string, error) {
			files, ok := Use(ctx, FileSystemKey)
			if !ok {
				return "", errors.New("no provider mounted under 'fs'")
			}
			path, pathOK := args["path"].(string)
			text, textOK := args["text"].(string)
			if !pathOK || !textOK {
				return "", errors.New("path and text must be strings")
			}
			if err := files.Write(path, text); err != nil {
				return "", err
			}
			return "wrote " + path, nil
		},
	}
	shell := ToolDefinition{
		Name:        "shell",
		Description: "Run one command line through the shell seam.",
		Params:      map[string]string{"command": "the command line to run"},
		Execute: func(runCtx context.Context, args map[string]any) (string, error) {
			executor, ok := Use(ctx, ShellKey)
			if !ok {
				return "", errors.New("no provider mounted under 'shell'")
			}
			command, ok := args["command"].(string)
			if !ok {
				return "", errors.New("command must be a string")
			}
			argv, err := SplitCommandLine(command)
			if err != nil {
				return "", err
			}
			return executor.Run(runCtx, argv)
		},
	}
	for _, tool := range []ToolDefinition{read, write, shell} {
		undo, err := tools.Register(tool)
		if err != nil {
			return err
		}
		if _, err := ctx.Effect(undo, tool.Name+" tool"); err != nil {
			undo()
			return err
		}
	}
	return nil
}
