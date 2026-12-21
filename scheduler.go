package harness

import (
	"context"
	"sync"
)

// AbortedBeforeDispatch is the result content for a call skipped on cancellation.
const AbortedBeforeDispatch = "aborted before dispatch"

type planEntry struct {
	index int
	call  ToolCall
	tool  *ToolDefinition
}

// Each exclusive call separates two runs of safe calls and runs by itself.
func buildBatches(plan []planEntry) [][]planEntry {
	var batches [][]planEntry
	for len(plan) > 0 {
		n := 1
		if plan[0].tool.safe() {
			for n < len(plan) && plan[n].tool.safe() {
				n++
			}
		}
		batches = append(batches, plan[:n])
		plan = plan[n:]
	}
	return batches
}

func executeToolCalls(ctx context.Context, session *Session, tools *ToolScope, calls []ToolCall, aborted func() bool) error {
	// Prepare the entire log of calls before any tool can run.
	plan := make([]planEntry, len(calls))
	for i, call := range calls {
		plan[i] = planEntry{index: i, call: call}
		if tools != nil {
			plan[i].tool = tools.resolve(call)
		}
		payload := map[string]any{"id": call.ID, "name": call.Name, "args": call.Args}
		if _, err := session.Append(EventToolCall, payload); err != nil {
			return err
		}
	}

	outcomes := make([]ToolResult, len(plan))
	dispatched := make([]bool, len(plan))
	for _, batch := range buildBatches(plan) {
		if (aborted != nil && aborted()) || ctx.Err() != nil {
			break
		}
		// Dispatch the whole batch. Each worker owns exactly one result slot.
		var wg sync.WaitGroup
		for _, entry := range batch {
			dispatched[entry.index] = true
			wg.Go(func() {
				if tools == nil {
					outcomes[entry.index] = unknownTool(entry.call)
				} else {
					outcomes[entry.index] = tools.executeResolved(ctx, entry.call, entry.tool)
				}
			})
		}
		// Finalize even if a worker requested cancellation.
		wg.Wait()
	}

	// Finish in model order so every logged call has a matching result.
	for _, entry := range plan {
		if !dispatched[entry.index] {
			outcomes[entry.index] = toolFailure(entry.call, AbortedBeforeDispatch)
		}
		if _, err := session.Append(EventToolResult, outcomes[entry.index].Payload()); err != nil {
			return err
		}
	}
	return nil
}
