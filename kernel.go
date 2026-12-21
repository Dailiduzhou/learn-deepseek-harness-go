package harness

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
)

var (
	ErrInactiveEffect         = errors.New("inactive effect")
	ErrServiceAlreadyProvided = errors.New("service already provided")
)

type FiberState string

const (
	FiberStateLoading  FiberState = "loading"
	FiberStateActive   FiberState = "active"
	FiberStateDisposed FiberState = "disposed"
)

// Fiber owns the effects of one plugin mount.
type Fiber struct {
	label     string
	mu        sync.Mutex
	state     FiberState
	disposers []func()
}

func (f *Fiber) Label() string { return f.label }

func (f *Fiber) State() FiberState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state
}

// Collect returns an undo that can also be called before the fiber is disposed.
func (f *Fiber) Collect(dispose func(), label string) (func(), error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.state == FiberStateDisposed {
		return nil, fmt.Errorf("%w: cannot register %s on disposed fiber %q", ErrInactiveEffect, label, f.label)
	}

	// Claim the cleanup before calling it so it can reenter Dispose safely.
	var done atomic.Bool
	undo := func() {
		if done.CompareAndSwap(false, true) {
			dispose()
		}
	}
	f.disposers = append(f.disposers, undo)
	return undo, nil
}

// Dispose runs outstanding cleanups in reverse registration order.
func (f *Fiber) Dispose() {
	f.mu.Lock()
	if f.state == FiberStateDisposed {
		f.mu.Unlock()
		return
	}
	f.state = FiberStateDisposed
	disposers := f.disposers
	f.disposers = nil
	f.mu.Unlock()

	for i := len(disposers) - 1; i >= 0; i-- {
		disposers[i]()
	}
}

type listener struct {
	callback func(...any)
}

type registry struct {
	mu        sync.RWMutex
	services  map[any]any
	listeners map[string][]*listener
}

// Context shares services and events while collecting effects on its own fiber.
type Context struct {
	root  *registry
	fiber *Fiber
}

func NewContext() *Context {
	return &Context{
		root: &registry{
			services:  make(map[any]any),
			listeners: make(map[string][]*listener),
		},
		fiber: &Fiber{label: "root", state: FiberStateActive},
	}
}

func (c *Context) Fiber() *Fiber { return c.fiber }

func (c *Context) Effect(dispose func(), label string) (func(), error) {
	return c.fiber.Collect(dispose, label)
}

// Plugin mounts a new view and rolls back its effects if apply fails.
func (c *Context) Plugin(label string, apply func(*Context) error) (*Fiber, error) {
	f := &Fiber{label: label, state: FiberStateLoading}
	if err := apply(&Context{root: c.root, fiber: f}); err != nil {
		f.Dispose()
		return nil, err
	}
	f.mu.Lock()
	if f.state == FiberStateLoading {
		f.state = FiberStateActive
	}
	f.mu.Unlock()
	return f, nil
}

// On gives each registration its own identity, even for repeated callbacks.
func (c *Context) On(event string, callback func(...any)) (func(), error) {
	r := c.root
	entry := &listener{callback: callback}
	r.mu.Lock()
	defer r.mu.Unlock()
	undo, err := c.Effect(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		list := r.listeners[event]
		if i := slices.Index(list, entry); i >= 0 {
			list = slices.Delete(list, i, i+1)
			if len(list) == 0 {
				delete(r.listeners, event)
			} else {
				r.listeners[event] = list
			}
		}
	}, "listener "+event)
	if err != nil {
		return nil, err
	}
	r.listeners[event] = append(r.listeners[event], entry)
	return undo, nil
}

// Emit delivers to a snapshot in registration order. Changes affect later emits.
func (c *Context) Emit(event string, args ...any) {
	r := c.root
	r.mu.RLock()
	list := slices.Clone(r.listeners[event])
	r.mu.RUnlock()
	for _, entry := range list {
		entry.callback(args...)
	}
}

// ServiceKey identifies a service by both name and type.
type ServiceKey[T any] struct{ name string }

func NewServiceKey[T any](name string) ServiceKey[T] { return ServiceKey[T]{name: name} }

func (k ServiceKey[T]) Name() string { return k.name }

// Provide publishes a service for the lifetime of the registering fiber.
func Provide[T any](ctx *Context, key ServiceKey[T], value T) (func(), error) {
	r := ctx.root
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.services[key]; exists {
		return nil, fmt.Errorf("%w: %q", ErrServiceAlreadyProvided, key.Name())
	}
	r.services[key] = value
	undo, err := ctx.Effect(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.services, key)
	}, "service "+key.Name())
	if err != nil {
		delete(r.services, key)
		return nil, err
	}
	return undo, nil
}

func Use[T any](ctx *Context, key ServiceKey[T]) (T, bool) {
	r := ctx.root
	r.mu.RLock()
	value, ok := r.services[key]
	r.mu.RUnlock()
	if value == nil { // A registered nil interface still counts as present.
		var zero T
		return zero, ok
	}
	return value.(T), true
}

func MustUse[T any](ctx *Context, key ServiceKey[T]) T {
	value, ok := Use(ctx, key)
	if !ok {
		panic(fmt.Sprintf("service %q is not provided", key.Name()))
	}
	return value
}
