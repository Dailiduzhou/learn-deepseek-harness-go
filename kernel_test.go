package harness

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestKernelMount(t *testing.T) {
	root := NewContext()
	if root.Fiber().Label() != "root" || root.Fiber().State() != FiberStateActive {
		t.Fatal("expected active root fiber")
	}
	key := NewServiceKey[func(string) string]("echo")
	var heard []string
	f, err := root.Plugin("echo", func(c *Context) error {
		if c.Fiber().Label() != "echo" || c.Fiber().State() != FiberStateLoading {
			t.Fatal("expected loading echo fiber")
		}
		if _, err := c.On("say", func(args ...any) {
			heard = append(heard, args[0].(string))
		}); err != nil {
			return err
		}
		_, err := Provide(c, key, func(s string) string { return "echo: " + s })
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if f.State() != FiberStateActive {
		t.Fatalf("state = %s", f.State())
	}
	root.Emit("say", "one")
	if !slices.Equal(heard, []string{"one"}) || MustUse(root, key)("hi") != "echo: hi" {
		t.Fatalf("echo failed, heard %v", heard)
	}
	f.Dispose()
	root.Emit("say", "two")
	if _, ok := Use(root, key); ok || !slices.Equal(heard, []string{"one"}) || f.State() != FiberStateDisposed {
		t.Fatalf("after disposal: service present %v, heard %v, state %s", ok, heard, f.State())
	}
}

func TestKernelCleanup(t *testing.T) {
	var order []string
	early := 0
	f, err := NewContext().Plugin("ordered", func(c *Context) error {
		for _, name := range []string{"a", "b", "c"} {
			if _, err := c.Effect(func() {
				if c.Fiber().State() != FiberStateDisposed {
					t.Error("cleanup before disposal")
				}
				c.Fiber().Dispose()
				order = append(order, name)
			}, name); err != nil {
				return err
			}
		}
		undo, err := c.Effect(func() { early++ }, "early")
		if err != nil {
			return err
		}
		undo()
		undo()
		if early != 1 {
			t.Fatalf("early cleanup count = %d", early)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	f.Dispose()
	f.Dispose()
	if early != 1 || !slices.Equal(order, []string{"c", "b", "a"}) {
		t.Fatalf("early cleanup count = %d, order = %v", early, order)
	}
}

func TestKernelDisposedDuringApply(t *testing.T) {
	root := NewContext()
	var view *Context
	f, err := root.Plugin("short", func(c *Context) error {
		view = c
		c.Fiber().Dispose()
		return nil
	})
	if err != nil || f != view.Fiber() || f.State() != FiberStateDisposed {
		t.Fatalf("disposed mount returned %v, %v", f, err)
	}
	check := func(undo func(), err error) {
		t.Helper()
		if undo != nil || !errors.Is(err, ErrInactiveEffect) {
			t.Fatalf("undo present %v, err %v", undo != nil, err)
		}
	}
	undo, err := f.Collect(func() {}, "late")
	check(undo, err)
	if !strings.Contains(err.Error(), `cannot register late on disposed fiber "short"`) {
		t.Fatal(err)
	}
	check(view.Effect(func() {}, "late"))
	check(view.On("say", func(...any) { t.Error("late listener ran") }))
	key := NewServiceKey[int]("late")
	check(Provide(view, key, 1))
	root.Emit("say")
	if _, ok := Use(root, key); ok {
		t.Fatal("late service leaked")
	}
}

func TestKernelSiblings(t *testing.T) {
	root := NewContext()
	var heard []string
	mount := func(name string, value int) *Fiber {
		t.Helper()
		f, err := root.Plugin(name, func(c *Context) error {
			if _, err := c.On("say", func(...any) { heard = append(heard, name) }); err != nil {
				return err
			}
			_, err := Provide(c, NewServiceKey[int](name), value)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	a := mount("a", 1)
	b := mount("b", 2)
	defer b.Dispose()
	root.Emit("say")
	a.Dispose()
	root.Emit("say")
	if !slices.Equal(heard, []string{"a", "b", "b"}) {
		t.Fatalf("heard %v", heard)
	}
	if _, ok := Use(root, NewServiceKey[int]("a")); ok || MustUse(root, NewServiceKey[int]("b")) != 2 {
		t.Fatal("unexpected services after removing a")
	}
}

func TestKernelServiceKeys(t *testing.T) {
	root := NewContext()
	key := NewServiceKey[int]("count")
	if key.Name() != "count" {
		t.Fatal(key.Name())
	}
	undo, err := Provide(root, key, 1)
	if err != nil {
		t.Fatal(err)
	}
	if u, err := Provide(root, NewServiceKey[int]("count"), 2); u != nil || !errors.Is(err, ErrServiceAlreadyProvided) {
		t.Fatalf("duplicate registration: %v", err)
	}
	other := NewServiceKey[any]("count")
	if _, err := Provide(root, other, nil); err != nil {
		t.Fatal(err)
	}
	if v, ok := Use(root, other); !ok || v != nil || MustUse(root, key) != 1 {
		t.Fatal("typed keys collided")
	}
	undo()
	if v, ok := Use(root, key); ok || v != 0 {
		t.Fatalf("missing service = %d, %v", v, ok)
	}
	if _, err := Provide(root, key, 3); err != nil {
		t.Fatal(err)
	}
	undo()
	if MustUse(root, key) != 3 {
		t.Fatal("stale undo removed replacement")
	}
}

func TestKernelMustUseMissing(t *testing.T) {
	defer func() {
		if p := recover(); !strings.Contains(fmt.Sprint(p), "missing-key") {
			t.Fatalf("unexpected panic: %v", p)
		}
	}()
	MustUse(NewContext(), NewServiceKey[int]("missing-key"))
}

func TestKernelFailedMount(t *testing.T) {
	root := NewContext()
	key := NewServiceKey[int]("partial")
	failure := errors.New("mount failed")
	cleaned := 0
	var partial *Fiber
	f, err := root.Plugin("broken", func(c *Context) error {
		partial = c.Fiber()
		if _, err := c.Effect(func() { cleaned++ }, "cleanup"); err != nil {
			return err
		}
		if _, err := c.On("say", func(...any) { t.Error("listener leaked") }); err != nil {
			return err
		}
		if _, err := Provide(c, key, 42); err != nil {
			return err
		}
		return failure
	})
	if f != nil || err != failure {
		t.Fatalf("failed mount returned %v, %v", f, err)
	}
	root.Emit("say")
	if _, ok := Use(root, key); ok || cleaned != 1 || partial.State() != FiberStateDisposed {
		t.Fatalf("service present %v, cleaned %d, state %s", ok, cleaned, partial.State())
	}
}

func TestKernelEmitSnapshot(t *testing.T) {
	root := NewContext()
	var calls []string
	var off func()
	var err error
	off, err = root.On("say", func(...any) {
		off()
		root.Emit("say", "nested")
	})
	if err != nil {
		t.Fatal(err)
	}
	record := func(args ...any) { calls = append(calls, args[0].(string)) }
	remove, err := root.On("say", record)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := root.On("say", record); err != nil {
		t.Fatal(err)
	}
	root.Emit("say", "outer")
	remove()
	root.Emit("say", "last")
	if !slices.Equal(calls, []string{"nested", "nested", "outer", "outer", "last"}) {
		t.Fatalf("calls = %v", calls)
	}
}

func TestKernelConcurrentLifecycle(t *testing.T) {
	root := NewContext()
	var calls, cleanups atomic.Int64
	var wg sync.WaitGroup
	for id := range 8 {
		wg.Go(func() {
			name := fmt.Sprint(id)
			key := NewServiceKey[int](name)
			for range 100 {
				f, err := root.Plugin(name, func(c *Context) error {
					if _, err := Provide(c, key, id); err != nil {
						return err
					}
					if _, err := c.On("tick", func(...any) { calls.Add(1) }); err != nil {
						return err
					}
					_, err := c.Effect(func() { cleanups.Add(1) }, "count")
					return err
				})
				if err != nil {
					t.Error(err)
					return
				}
				root.Emit("tick")
				if v, ok := Use(root, key); !ok || v != id {
					t.Errorf("service = %d, %v", v, ok)
				}
				f.Dispose()
			}
		})
	}
	wg.Wait()
	before := calls.Load()
	root.Emit("tick")
	if before < 800 || calls.Load() != before || cleanups.Load() != 800 {
		t.Fatalf("calls before/after = %d/%d, cleanups = %d", before, calls.Load(), cleanups.Load())
	}
}

func TestKernelConcurrentUndo(t *testing.T) {
	c := NewContext()
	var count atomic.Int64
	undo, err := c.Effect(func() { count.Add(1) }, "once")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(undo)
		wg.Go(c.Fiber().Dispose)
	}
	wg.Wait()
	if count.Load() != 1 {
		t.Fatalf("cleanup count = %d", count.Load())
	}
}
