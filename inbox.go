package harness

import (
	"errors"
	"sync"
)

type InboxTarget string

const (
	InboxTargetNextTurn InboxTarget = "next-turn"
	InboxTargetNextStep InboxTarget = "next-step"
)

var ErrUnknownInboxTarget = errors.New("unknown inbox target")

// Inbox holds routed input until the loop claims it at a step boundary.
type Inbox struct {
	mu      sync.Mutex
	pending map[InboxTarget][]map[string]any
}

func NewInbox() *Inbox {
	return &Inbox{pending: make(map[InboxTarget][]map[string]any)}
}

func (i *Inbox) Insert(target InboxTarget, payload map[string]any) error {
	if target != InboxTargetNextTurn && target != InboxTargetNextStep {
		return ErrUnknownInboxTarget
	}
	msg := cloneJSONValue(payload).(map[string]any)
	i.mu.Lock()
	defer i.mu.Unlock()
	i.pending[target] = append(i.pending[target], msg)
	return nil
}

// Claim transfers all pending context, followed by at most one opening prompt.
func (i *Inbox) Claim(target InboxTarget) []map[string]any {
	i.mu.Lock()
	defer i.mu.Unlock()
	messages := i.pending[InboxTargetNextStep]
	delete(i.pending, InboxTargetNextStep)
	prompts := i.pending[InboxTargetNextTurn]
	if target == InboxTargetNextTurn && len(prompts) > 0 {
		messages = append(messages, prompts[0])
		prompts[0] = nil
		i.pending[InboxTargetNextTurn] = prompts[1:]
	}
	return messages
}

func (i *Inbox) Has(target InboxTarget) bool {
	i.mu.Lock()
	defer i.mu.Unlock()
	return len(i.pending[target]) > 0
}

func (i *Inbox) Clear() {
	i.mu.Lock()
	defer i.mu.Unlock()
	clear(i.pending)
}
