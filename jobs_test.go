package harness

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
)

const completedNotice = "job job-1 (echo hi) finished: completed"

// Once started, this shell deliberately ignores cancellation so a killed job
// can still produce output. Tests control when Run returns.
type gateShellExecutor struct {
	gate chan struct{}
	open func()
	ctx  context.Context
}

func (g *gateShellExecutor) Run(ctx context.Context, argv []string) (string, error) {
	g.ctx = ctx
	<-g.gate
	if len(argv) > 0 && argv[0] == "boom" {
		return "", errors.New("the command failed")
	}
	return strings.Join(argv, " "), nil
}

func jobAgent(t *testing.T, ctx *Context, id string, responses ...ScriptedResponse) *Agent {
	t.Helper()
	model := NewScriptedModelWithResponses(responses...)
	agent := NewAgent(NewSession(id, nil), model.Stream,
		WithTools(MustUse(ctx, ToolsKey).Scope(id)), WithSystemPrompt(MustUse(ctx, SystemPromptKey)))
	mountCapability(t, ctx, "job tools", JobToolsPlugin(JobOwner{ID: id, Agent: agent}))
	return agent
}

func setupJobs(t *testing.T, responses ...ScriptedResponse) (*Context, *gateShellExecutor, *Agent) {
	t.Helper()
	_, ctx, _ := mountPrompt(t)
	mountCapability(t, ctx, "tools", ToolsPlugin)
	mountCapability(t, ctx, "jobs", JobsPlugin)
	g := &gateShellExecutor{gate: make(chan struct{})}
	g.open = sync.OnceFunc(func() { close(g.gate) })
	t.Cleanup(g.open)
	mountCapability(t, ctx, "shell", ProvidePlugin[ShellExecutor](ShellKey, g))
	return ctx, g, jobAgent(t, ctx, "a1", responses...)
}

func shellJobCall(id, command, delivery string) ToolCall {
	return ToolCall{id, "shell_job", map[string]any{"command": command, "delivery": delivery}}
}

func jobControl(id, name, jobID string) ToolCall {
	return ToolCall{id, name, map[string]any{"job_id": jobID}}
}

func jobCalls(calls ...ToolCall) ScriptedResponse {
	return ScriptedResponse{ToolCalls: calls}
}

// Wait for both the shell and its watcher, including any wakeup turn.
func finishJob(t *testing.T, g *gateShellExecutor, agent *Agent) {
	t.Helper()
	g.open()
	synctest.Wait()
	if agent.Status() != AgentStatusIdle {
		t.Fatal("agent did not return to idle")
	}
}

func TestJobsIDOutlivesTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, gate, agent := setupJobs(t,
			jobCalls(shellJobCall("c1", "echo hi", "wakeup")), ScriptedResponse{Text: "started it"},
			jobCalls(jobControl("c2", "job_output", "job-1")), ScriptedResponse{Text: "all done"},
		)
		sendTurn(t, agent, "run echo hi")
		s := agent.Session()
		first := inboxTurn{[]string{"run echo hi"}, []any{nil, "completed"}}
		checkInboxTurns(t, s, first)
		start := ToolResult{"c1", "shell_job", false, "started job-1"}
		checkToolResults(t, s, start)
		if snap, err := MustUse(ctx, JobsKey).Output("job-1", "a1"); err != nil || snap != (JobOutputSnapshot{Status: JobStatusRunning}) {
			t.Fatalf("before gate opened: %+v, %v", snap, err)
		}
		finishJob(t, gate, agent)
		checkInboxTurns(t, s, first, inboxTurn{[]string{completedNotice}, []any{nil, "completed"}})
		checkToolResults(t, s, start, ToolResult{"c2", "job_output", false, "completed; output: echo hi"})
	})
}

func TestJobsBusySettlementParksAtBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, gate, agent := setupJobs(t,
			jobCalls(shellJobCall("c1", "echo hi", "wakeup"), ToolCall{ID: "c2", Name: "waiter"}),
			ScriptedResponse{Text: "saw the notice"},
		)
		gate.open()
		registerTool(t, MustUse(ctx, ToolsKey), ToolDefinition{Name: "waiter", Execute: func(context.Context, map[string]any) (string, error) {
			synctest.Wait()
			if !agent.Inbox().Has(InboxTargetNextStep) || agent.stepWake {
				return "", errors.New("notice did not park at the next step")
			}
			return "held the step open", nil
		}})
		sendTurn(t, agent, "run it and wait")
		s := agent.Session()
		checkInboxTurns(t, s, inboxTurn{[]string{"run it and wait", completedNotice}, []any{nil, "completed"}})
		checkToolResults(t, s, ToolResult{"c1", "shell_job", false, "started job-1"},
			ToolResult{"c2", "waiter", false, "held the step open"})
		var events []string
		for _, e := range s.Log() {
			if e.Type != EventRequestHeader && e.Type != EventAssistantChunk {
				events = append(events, e.Type)
			}
		}
		want := []string{EventTurnStart, EventStepStart, EventUserMessage, EventAssistantMessage,
			EventToolCall, EventToolCall, EventToolResult, EventToolResult, EventStepEnd,
			EventStepStart, EventUserMessage, EventAssistantMessage, EventStepEnd, EventTurnEnd}
		if !slices.Equal(events, want) {
			t.Fatalf("unexpected notice boundary: %v", events)
		}
	})
}

func TestJobsOwnerFence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, gate, a := setupJobs(t,
			jobCalls(shellJobCall("c1", "echo hi", "quiet")), ScriptedResponse{Text: "ok"},
			jobCalls(ToolCall{ID: "c2", Name: "job_list"}), ScriptedResponse{Text: "mine is still there"},
		)
		b := jobAgent(t, ctx, "b1",
			jobCalls(jobControl("d1", "job_output", "job-1"), jobControl("d2", "job_kill", "job-1"),
				jobControl("d3", "job_output", "job-9"), ToolCall{ID: "d4", Name: "job_list"}),
			ScriptedResponse{Text: "denied everywhere"},
		)
		sendTurn(t, a, "start something")
		sendTurn(t, b, "read and kill a1's job")
		const denied = `job not owned by this session: no job "job-1" owned by this session`
		checkToolResults(t, b.Session(),
			ToolResult{"d1", "job_output", true, denied},
			ToolResult{"d2", "job_kill", true, denied},
			ToolResult{"d3", "job_output", true, strings.ReplaceAll(denied, "job-1", "job-9")},
			ToolResult{"d4", "job_list", false, "(no jobs)"},
		)
		sendTurn(t, a, "list my jobs")
		checkToolResults(t, a.Session(), ToolResult{"c1", "shell_job", false, "started job-1"},
			ToolResult{"c2", "job_list", false, "job-1 [shell] echo hi: running"})
		finishJob(t, gate, a)
		checkInboxTurns(t, a.Session(), inboxTurn{[]string{"start something"}, []any{nil, "completed"}},
			inboxTurn{[]string{"list my jobs"}, []any{nil, "completed"}})
	})
}

func registerJobCanceller(t *testing.T, ctx *Context, agent *Agent) {
	t.Helper()
	registerTool(t, MustUse(ctx, ToolsKey), ToolDefinition{Name: "canceller", Execute: func(context.Context, map[string]any) (string, error) {
		agent.Cancel()
		return "cancelled", nil
	}})
}

func TestJobsTurnCancelNeverReachesJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, gate, agent := setupJobs(t,
			jobCalls(shellJobCall("c1", "echo hi", "wakeup"), ToolCall{ID: "c2", Name: "canceller"}),
			ScriptedResponse{Text: "the job survived the cancel"},
		)
		registerJobCanceller(t, ctx, agent)
		turnCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		if err := agent.Send(turnCtx, "start then cancel"); err != nil {
			t.Fatal(err)
		}
		cancel()
		synctest.Wait()
		if agent.Status() != AgentStatusIdle || gate.ctx == nil || gate.ctx.Err() != nil {
			t.Fatal("expected an idle agent and a live job")
		}
		first := inboxTurn{[]string{"start then cancel"}, []any{"aborted"}}
		checkInboxTurns(t, agent.Session(), first)
		checkToolResults(t, agent.Session(), ToolResult{"c1", "shell_job", false, "started job-1"},
			ToolResult{"c2", "canceller", false, "cancelled"})
		finishJob(t, gate, agent)
		checkInboxTurns(t, agent.Session(), first, inboxTurn{[]string{completedNotice}, []any{"completed"}})
	})
}

func TestJobsPreAbortedCallFailsNotNoops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, gate, agent := setupJobs(t,
			jobCalls(ToolCall{ID: "c1", Name: "canceller"}, shellJobCall("c2", "echo hi", "wakeup")),
			jobCalls(ToolCall{ID: "c3", Name: "job_list"}), ScriptedResponse{Text: "nothing is running"},
		)
		registerJobCanceller(t, ctx, agent)
		sendTurn(t, agent, "cancel first")
		sendTurn(t, agent, "what is running?")
		finishJob(t, gate, agent)
		if gate.ctx != nil {
			t.Fatal("skipped call started a shell")
		}
		checkToolResults(t, agent.Session(),
			ToolResult{"c1", "canceller", false, "cancelled"},
			ToolResult{"c2", "shell_job", true, "aborted before dispatch"},
			ToolResult{"c3", "job_list", false, "(no jobs)"},
		)
		checkSchedulerSteps(t, agent.Session(), "aborted", nil, "completed")
	})
}

func TestJobsKillWinsRace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, gate, agent := setupJobs(t,
			jobCalls(shellJobCall("c1", "echo hi", "quiet")), ScriptedResponse{Text: "started"},
			jobCalls(jobControl("c2", "job_kill", "job-1")), ScriptedResponse{Text: "killed it"},
			jobCalls(jobControl("c3", "job_output", "job-1")), ScriptedResponse{Text: "still killed"},
		)
		sendTurn(t, agent, "start")
		synctest.Wait() // Run has entered the gate before cancellation.
		sendTurn(t, agent, "kill")
		if gate.ctx == nil || !errors.Is(gate.ctx.Err(), context.Canceled) {
			t.Fatal("kill did not cancel the running shell")
		}
		finishJob(t, gate, agent)
		sendTurn(t, agent, "output")
		checkToolResults(t, agent.Session(),
			ToolResult{"c1", "shell_job", false, "started job-1"},
			ToolResult{"c2", "job_kill", false, "job job-1: killed"},
			ToolResult{"c3", "job_output", false, "killed; output: echo hi"},
		)
		checkInboxTurns(t, agent.Session(), inboxTurn{[]string{"start"}, []any{nil, "completed"}},
			inboxTurn{[]string{"kill"}, []any{nil, "completed"}},
			inboxTurn{[]string{"output"}, []any{nil, "completed"}})
	})
}

func TestJobsCompletionWinsRace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, gate, agent := setupJobs(t,
			jobCalls(shellJobCall("c1", "echo hi", "wakeup")), ScriptedResponse{Text: "started"},
			ScriptedResponse{Text: "noted"},
			jobCalls(jobControl("c2", "job_kill", "job-1")), ScriptedResponse{Text: "too late"},
		)
		sendTurn(t, agent, "start")
		finishJob(t, gate, agent)
		sendTurn(t, agent, "kill")
		checkToolResults(t, agent.Session(), ToolResult{"c1", "shell_job", false, "started job-1"},
			ToolResult{"c2", "job_kill", false, "job job-1: completed"})
		checkInboxTurns(t, agent.Session(), inboxTurn{[]string{"start"}, []any{nil, "completed"}},
			inboxTurn{[]string{completedNotice}, []any{"completed"}},
			inboxTurn{[]string{"kill"}, []any{nil, "completed"}})
	})
}

func TestJobsFailureSettlesFailed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, gate, agent := setupJobs(t,
			jobCalls(shellJobCall("c1", "boom now", "wakeup")), ScriptedResponse{Text: "started"},
			jobCalls(jobControl("c2", "job_output", "job-1")), ScriptedResponse{Text: "it failed"},
		)
		sendTurn(t, agent, "boom")
		finishJob(t, gate, agent)
		checkInboxTurns(t, agent.Session(), inboxTurn{[]string{"boom"}, []any{nil, "completed"}},
			inboxTurn{[]string{"job job-1 (boom now) finished: failed"}, []any{nil, "completed"}})
		checkToolResults(t, agent.Session(), ToolResult{"c1", "shell_job", false, "started job-1"},
			ToolResult{"c2", "job_output", false, "failed; output: (none)"})
	})
}

func TestJobsPluginReversible(t *testing.T) {
	ctx := NewContext()
	mountCapability(t, ctx, "tools", ToolsPlugin)
	tools := MustUse(ctx, ToolsKey)
	owner := JobOwner{ID: "a1"}
	scope := tools.Scope(owner.ID)
	fiber := mountCapability(t, ctx, "job tools", JobToolsPlugin(owner))
	var names []string
	for _, schema := range scope.Schemas() {
		names = append(names, schema.Name)
		safe := schema.Name == "job_output" || schema.Name == "job_list"
		if scope.IsSafe(ToolCall{Name: schema.Name}) != safe {
			t.Errorf("wrong concurrency setting for %q", schema.Name)
		}
		if _, ok := schema.Params["owner"]; ok {
			t.Errorf("owner exposed by %q", schema.Name)
		}
	}
	if !slices.Equal(names, []string{"shell_job", "job_output", "job_kill", "job_list"}) || len(tools.Schemas("b1")) != 0 {
		t.Fatalf("unexpected scoped tools: %v", names)
	}
	fiber.Dispose()
	if got := scope.Schemas(); len(got) != 0 {
		t.Fatalf("tools after dispose: %v", got)
	}
	if _, err := scope.Register(constantTool("job_list", "original")); err != nil {
		t.Fatal(err)
	}
	if _, err := ctx.Plugin("conflict", JobToolsPlugin(owner)); !errors.Is(err, ErrToolExists) {
		t.Fatalf("conflicting mount: %v", err)
	}
	if got := scope.Schemas(); len(got) != 1 || got[0].Name != "job_list" {
		t.Fatalf("tools after rollback: %v", got)
	}
}

func TestJobsSettlementDuringCancel(t *testing.T) {
	for _, cancelFirst := range []bool{false, true} {
		name := "notice before cancel"
		if cancelFirst {
			name = "notice after cancel"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, gate, agent := setupJobs(t,
					jobCalls(shellJobCall("c1", "echo hi", "wakeup"), ToolCall{ID: "c2", Name: "canceller"}),
					ScriptedResponse{Text: "noted"},
				)
				registerTool(t, MustUse(ctx, ToolsKey), ToolDefinition{Name: "canceller", Execute: func(context.Context, map[string]any) (string, error) {
					target := InboxTargetNextStep
					if cancelFirst {
						agent.Cancel()
						target = InboxTargetNextTurn
					}
					gate.open()
					synctest.Wait()
					if !agent.Inbox().Has(target) {
						t.Errorf("missing %s notice", target)
					}
					if !cancelFirst {
						agent.Cancel()
					}
					// A second cancellation during unwind must preserve the notice.
					agent.Cancel()
					return "cancelled", nil
				}})
				sendTurn(t, agent, "start then cancel")
				checkInboxTurns(t, agent.Session(), inboxTurn{[]string{"start then cancel"}, []any{"aborted"}},
					inboxTurn{[]string{completedNotice}, []any{"completed"}})
			})
		})
	}
}

func TestJobsNoticeDuringTurnEnd(t *testing.T) {
	var agent *Agent
	var once sync.Once
	s := NewSession("late", func(_ *Session, e SessionEvent) {
		if e.Type == EventTurnEnd {
			once.Do(func() {
				if err := agent.Notify(t.Context(), "late notice"); err != nil {
					t.Error(err)
				}
			})
		}
	})
	agent = NewAgent(s, NewScriptedModel("done", "noted").Stream)
	sendTurn(t, agent, "hi")
	checkInboxTurns(t, s, inboxTurn{[]string{"hi"}, []any{"completed"}},
		inboxTurn{[]string{"late notice"}, []any{"completed"}})
}

func TestJobsRegistryProtocol(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewJobRegistry()
		owner := JobOwner{ID: "a1"}
		startErr := errors.New("cannot start")
		attempts := 0
		refuse := func() (JobRun, error) {
			attempts++
			return JobRun{}, startErr
		}
		if id, err := r.Start("task", "bad", owner, refuse, "bad"); id != "" || !errors.Is(err, ErrUnknownJobDelivery) || attempts != 0 {
			t.Fatalf("bad delivery: %q, %v, attempts %d", id, err, attempts)
		}
		if id, err := r.Start("task", "bad", owner, refuse, JobDeliveryQuiet); id != "" || err != startErr || len(r.ListFor(owner.ID)) != 0 {
			t.Fatalf("failed start: %q, %v, jobs %v", id, err, r.ListFor(owner.ID))
		}
		run := func() (JobRun, error) {
			return JobRun{
				Cancel:     func() {},
				Done:       func() (JobStatus, string) { return JobStatusFailed, "failed after writing" },
				ReadOutput: func() string { return "partial" },
			}, nil
		}
		for _, id := range []string{"a1", "b1", "a1"} {
			if _, err := r.Start("task", "read", JobOwner{ID: id}, run, JobDeliveryWakeup); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		want := []JobSummary{{"job-1", "task", "read", JobStatusFailed}, {"job-3", "task", "read", JobStatusFailed}}
		if got := r.ListFor(owner.ID); !slices.Equal(got, want) {
			t.Fatalf("jobs: %v, want %v", got, want)
		}
		if got := r.jobs["job-1"].outcome; got == nil || *got != (JobOutcome{JobStatusFailed, "failed after writing"}) {
			t.Fatalf("outcome: %+v", got)
		}
		if _, err := r.Output("job-2", owner.ID); !errors.Is(err, ErrJobNotOwned) {
			t.Fatalf("foreign output: %v", err)
		}
		if _, err := r.Kill("missing", owner.ID); !errors.Is(err, ErrJobNotOwned) {
			t.Fatalf("unknown kill: %v", err)
		}
		if got, err := r.Output("job-1", owner.ID); err != nil || got != (JobOutputSnapshot{JobStatusFailed, "partial"}) {
			t.Fatalf("failed output: %+v, %v", got, err)
		}
	})
}

func TestJobsConcurrentSettlement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewJobRegistry()
		agent := NewAgent(NewSession("a1", nil), NewScriptedModel("noted").Stream)
		start := make(chan struct{})
		id, err := r.Start("task", "work", JobOwner{"a1", agent}, func() (JobRun, error) {
			return JobRun{
				Cancel: func() { r.ListFor("a1") },
				Done: func() (JobStatus, string) {
					<-start
					return JobStatusCompleted, ""
				},
				ReadOutput: func() string { return r.ListFor("a1")[0].Label },
			}, nil
		}, JobDeliveryWakeup)
		if err != nil {
			t.Fatal(err)
		}
		const n = 16
		results := make(chan JobStatus, n)
		for range n {
			go func() {
				<-start
				status, err := r.Kill(id, "a1")
				if err != nil {
					t.Error(err)
				}
				results <- status
			}()
			go func() {
				<-start
				if got, err := r.Output(id, "a1"); err != nil || got.Output != "work" {
					t.Errorf("concurrent output: %+v, %v", got, err)
				}
			}()
		}
		close(start)
		synctest.Wait()
		status := r.ListFor("a1")[0].Status
		if status != JobStatusKilled && status != JobStatusCompleted {
			t.Fatalf("unexpected settlement: %s", status)
		}
		for range n {
			if got := <-results; got != status {
				t.Fatalf("kill returned %s, settled %s", got, status)
			}
		}
		notice := "job job-1 (work) finished: " + string(status)
		checkInboxTurns(t, agent.Session(), inboxTurn{[]string{notice}, []any{"completed"}})
	})
}

func TestJobsLateProviders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := NewContext()
		mountCapability(t, ctx, "tools", ToolsPlugin)
		mountCapability(t, ctx, "job tools", JobToolsPlugin(JobOwner{ID: "a1"}))
		scope := MustUse(ctx, ToolsKey).Scope("a1")
		call := shellJobCall("c1", `echo "hi there"`, "quiet")
		if got := scope.Execute(t.Context(), call); !got.IsError || !strings.Contains(got.Content, "'jobs'") {
			t.Fatalf("missing registry: %+v", got)
		}
		mountCapability(t, ctx, "jobs", JobsPlugin)
		if got := scope.Execute(t.Context(), call); !got.IsError || !strings.Contains(got.Content, "'shell'") {
			t.Fatalf("missing shell: %+v", got)
		}
		mountCapability(t, ctx, "shell", ProvidePlugin[ShellExecutor](ShellKey, EchoShellExecutor{}))
		if got := scope.Execute(t.Context(), shellJobCall("bad", `echo "`, "quiet")); !got.IsError {
			t.Fatalf("malformed command: %+v", got)
		}
		if got := scope.Execute(t.Context(), call); got.IsError || got.Content != "started job-1" {
			t.Fatalf("start: %+v", got)
		}
		synctest.Wait()
		if got := scope.Execute(t.Context(), jobControl("c2", "job_output", "job-1")); got.IsError || got.Content != "completed; output: echo hi there" {
			t.Fatalf("output: %+v", got)
		}
	})
}

func TestJobToolsRejectEmptyOwner(t *testing.T) {
	ctx := NewContext()
	mountCapability(t, ctx, "tools", ToolsPlugin)
	if _, err := ctx.Plugin("job tools", JobToolsPlugin(JobOwner{})); err == nil {
		t.Error("accepted empty owner")
	}
	if got := MustUse(ctx, ToolsKey).Schemas(""); len(got) != 0 {
		t.Fatalf("global tools = %v", got)
	}
}

func TestJobsUnmountCancelsRunningWithoutWakeup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := NewContext()
		fiber := mountCapability(t, ctx, "jobs", JobsPlugin)
		r := MustUse(ctx, JobsKey)
		owner := JobOwner{"a", NewAgent(NewSession("s", nil), NewScriptedModel("noted").Stream)}
		canceled := 0
		for _, label := range []string{"finished", "first", "second"} {
			_, err := r.Start("test", label, owner, func() (JobRun, error) {
				if label == "finished" {
					return JobRun{
						Cancel: func() { t.Error("canceled a completed job") },
						Done:   func() (JobStatus, string) { return JobStatusCompleted, "" },
					}, nil
				}
				stop := make(chan struct{})
				return JobRun{
					Cancel: func() {
						r.ListFor(owner.ID) // Cancellation may reenter the registry.
						canceled++
						close(stop)
					},
					Done: func() (JobStatus, string) {
						<-stop
						return JobStatusCompleted, "late"
					},
				}, nil
			}, JobDeliveryWakeup)
			if err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		before := owner.Agent.Session().Len()
		fiber.Dispose()
		if canceled != 2 {
			t.Errorf("unmount canceled %d jobs, want 2", canceled)
		}
		r.Close()
		synctest.Wait()
		rows := r.ListFor(owner.ID)
		if len(rows) != 3 || rows[0].Status != JobStatusCompleted || rows[1].Status != JobStatusKilled || rows[2].Status != JobStatusKilled {
			t.Fatalf("jobs after unmount = %+v", rows)
		}
		if owner.Agent.Session().Len() != before {
			t.Fatal("unmount woke the owner")
		}
	})
}

func TestJobsCloseDuringStart(t *testing.T) {
	r := NewJobRegistry()
	canceled := false
	start := func() (JobRun, error) {
		r.Close()
		return JobRun{Cancel: func() { canceled = true }}, nil
	}
	owner := JobOwner{ID: "a"}
	id, err := r.Start("test", "in flight", owner, start, JobDeliveryQuiet)
	if err == nil || id != "" || !canceled || len(r.ListFor(owner.ID)) != 0 {
		t.Fatalf("start during close: id = %q, err = %v, canceled = %t", id, err, canceled)
	}
	canceled = false
	if _, err := r.Start("test", "late", owner, start, JobDeliveryQuiet); err == nil || canceled {
		t.Fatal("closed registry accepted or ran a new producer")
	}
}

func TestJobsDonePanicSettlesFailed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewJobRegistry()
		agent := NewAgent(NewSession("s", nil), NewScriptedModel("noted").Stream)
		id, err := r.Start("test", "work", JobOwner{"a", agent}, func() (JobRun, error) {
			return JobRun{Done: func() (JobStatus, string) { panic("broken watcher") }}, nil
		}, JobDeliveryWakeup)
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := r.jobs[id].outcome; got == nil || *got != (JobOutcome{JobStatusFailed, "panic: broken watcher"}) {
			t.Fatalf("panic outcome = %+v", got)
		}
		checkInboxTurns(t, agent.Session(), inboxTurn{[]string{"job job-1 (work) finished: failed"}, []any{"completed"}})
	})
}

func TestJobsNotifyPanicPreservesOutcome(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewJobRegistry()
		s := NewSession("s", func(*Session, SessionEvent) { panic("subscriber failed") })
		owner := JobOwner{"a", NewAgent(s, nil)}
		done := make(chan struct{})
		id, err := r.Start("test", "work", owner, func() (JobRun, error) {
			return JobRun{
				Cancel: func() {},
				Done: func() (JobStatus, string) {
					<-done
					return JobStatusCompleted, "late"
				},
			}, nil
		}, JobDeliveryWakeup)
		if err != nil {
			t.Fatal(err)
		}
		// Deliver from Kill so the watcher's recovery cannot mask a notify panic.
		status, err := r.Kill(id, owner.ID)
		close(done)
		synctest.Wait()
		if err != nil || status != JobStatusKilled || r.ListFor(owner.ID)[0].Status != JobStatusKilled {
			t.Fatalf("kill after notify panic = %q, %v", status, err)
		}
		if s.Len() != 1 || owner.Agent.Status() != AgentStatusIdle {
			t.Fatal("expected one failed wakeup and an idle agent")
		}
	})
}
