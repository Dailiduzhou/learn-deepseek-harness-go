package harness

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
)

type JobDelivery string

const (
	JobDeliveryQuiet  JobDelivery = "quiet"
	JobDeliveryWakeup JobDelivery = "wakeup"
)

type JobStatus string

const (
	JobStatusRunning   JobStatus = "running"
	JobStatusCompleted JobStatus = "completed"
	JobStatusFailed    JobStatus = "failed"
	JobStatusKilled    JobStatus = "killed"
)

var (
	ErrUnknownJobDelivery = errors.New("unknown job delivery")
	ErrJobNotOwned        = errors.New("job not owned by this session")
	errJobRegistryClosed  = errors.New("job registry closed")
	JobsKey               = NewServiceKey[*JobRegistry]("jobs")
)

type JobOwner struct {
	ID    string
	Agent *Agent
}

// JobRun hands already-started work to the registry. Cancel is best effort.
// ReadOutput may run concurrently with Cancel and the watcher waiting in Done.
type JobRun struct {
	Cancel     func()
	Done       func() (JobStatus, string)
	ReadOutput func() string
}

type JobOutcome struct {
	Status JobStatus
	Detail string
}

type JobOutputSnapshot struct {
	Status JobStatus
	Output string
}

type JobSummary struct {
	ID     string
	Kind   string
	Label  string
	Status JobStatus
}

type jobRecord struct {
	id, kind, label string
	owner           JobOwner
	run             JobRun
	delivery        JobDelivery
	outcome         *JobOutcome
}

// The registry lock protects the transition from running to a fixed outcome.
func (j *jobRecord) status() JobStatus {
	if j.outcome == nil {
		return JobStatusRunning
	}
	return j.outcome.Status
}

type JobRegistry struct {
	mu     sync.Mutex
	jobs   map[string]*jobRecord
	order  []string
	count  int
	closed bool
}

func NewJobRegistry() *JobRegistry {
	return &JobRegistry{jobs: make(map[string]*jobRecord)}
}

// Start publishes an ID only after the producer has successfully started work.
func (r *JobRegistry) Start(kind, label string, owner JobOwner, run func() (JobRun, error), delivery JobDelivery) (string, error) {
	if delivery != JobDeliveryQuiet && delivery != JobDeliveryWakeup {
		return "", fmt.Errorf("%w: %q", ErrUnknownJobDelivery, delivery)
	}
	r.mu.Lock()
	closed := r.closed
	r.mu.Unlock()
	if closed {
		return "", errJobRegistryClosed
	}
	started, err := run()
	if err != nil {
		return "", err
	}

	r.mu.Lock()
	// The plugin may have been disposed while the producer was starting.
	if r.closed {
		r.mu.Unlock()
		if started.Cancel != nil {
			started.Cancel()
		}
		return "", errJobRegistryClosed
	}
	r.count++
	id := fmt.Sprintf("job-%d", r.count)
	job := &jobRecord{id: id, kind: kind, label: label, owner: owner, run: started, delivery: delivery}
	r.jobs[id] = job
	r.order = append(r.order, id)
	r.mu.Unlock()

	go func() {
		defer func() {
			if v := recover(); v != nil {
				r.settle(job, JobStatusFailed, fmt.Sprintf("panic: %v", v))
			}
		}()
		status, detail := started.Done()
		r.settle(job, status, detail)
	}()
	return id, nil
}

// Close stops accepting work and settles running jobs without waking their owners.
func (r *JobRegistry) Close() {
	r.mu.Lock()
	r.closed = true
	var cancels []func()
	for _, job := range r.jobs {
		if job.outcome == nil {
			job.outcome = &JobOutcome{Status: JobStatusKilled}
			if job.run.Cancel != nil {
				cancels = append(cancels, job.run.Cancel)
			}
		}
	}
	r.mu.Unlock()

	// Cancellation may call back into the registry or unblock Done immediately.
	for _, cancel := range cancels {
		cancel()
	}
}

// fenced requires r.mu. Missing and foreign jobs have the same denial.
func (r *JobRegistry) fenced(jobID, callerID string) (*jobRecord, error) {
	job := r.jobs[jobID]
	if job == nil || job.owner.ID != callerID {
		return nil, fmt.Errorf("%w: no job %q owned by this session", ErrJobNotOwned, jobID)
	}
	return job, nil
}

func (r *JobRegistry) Output(jobID, callerID string) (JobOutputSnapshot, error) {
	r.mu.Lock()
	job, err := r.fenced(jobID, callerID)
	if err != nil {
		r.mu.Unlock()
		return JobOutputSnapshot{}, err
	}
	status := job.status()
	r.mu.Unlock()
	return JobOutputSnapshot{Status: status, Output: job.run.ReadOutput()}, nil
}

func (r *JobRegistry) Kill(jobID, callerID string) (JobStatus, error) {
	r.mu.Lock()
	job, err := r.fenced(jobID, callerID)
	r.mu.Unlock()
	if err != nil {
		return "", err
	}
	job.run.Cancel()
	return r.settle(job, JobStatusKilled, ""), nil
}

func (r *JobRegistry) ListFor(callerID string) []JobSummary {
	r.mu.Lock()
	defer r.mu.Unlock()
	var rows []JobSummary
	for _, id := range r.order {
		job := r.jobs[id]
		if job.owner.ID == callerID {
			rows = append(rows, JobSummary{ID: id, Kind: job.kind, Label: job.label, Status: job.status()})
		}
	}
	return rows
}

func (r *JobRegistry) settle(job *jobRecord, status JobStatus, detail string) JobStatus {
	r.mu.Lock()
	if job.outcome != nil {
		r.mu.Unlock()
		return job.outcome.Status
	}
	job.outcome = &JobOutcome{Status: status, Detail: detail}
	r.mu.Unlock()

	// Delivery can drive a whole turn, including calls back into this registry.
	r.notify(job)
	return status
}

func (r *JobRegistry) notify(job *jobRecord) {
	if job.delivery != JobDeliveryWakeup || job.owner.Agent == nil {
		return
	}
	// A panic in the owner's turn cannot change the already settled outcome.
	defer func() { _ = recover() }()
	notice := fmt.Sprintf("job %s (%s) finished: %s", job.id, job.label, job.outcome.Status)
	_ = job.owner.Agent.Notify(context.Background(), notice)
}

func JobsPlugin(ctx *Context) error {
	registry := NewJobRegistry()
	if _, err := ctx.Effect(registry.Close, "jobs cleanup"); err != nil {
		return err
	}
	_, err := Provide(ctx, JobsKey, registry)
	return err
}

func startShellJob(shell ShellExecutor, argv []string) JobRun {
	jobCtx, jobCancel := context.WithCancel(context.Background())
	doneCh := make(chan struct{})
	var mu sync.Mutex
	var output string
	var runErr error

	go func() {
		defer close(doneCh)
		defer jobCancel()
		// The tool's panic recovery cannot reach this goroutine.
		defer func() {
			if v := recover(); v != nil {
				mu.Lock()
				runErr = fmt.Errorf("panic: %v", v)
				mu.Unlock()
			}
		}()
		if jobCtx.Err() != nil {
			return
		}
		out, err := shell.Run(jobCtx, argv)
		mu.Lock()
		output, runErr = out, err
		mu.Unlock()
	}()

	return JobRun{
		Cancel: jobCancel,
		Done: func() (JobStatus, string) {
			<-doneCh
			mu.Lock()
			defer mu.Unlock()
			if runErr != nil {
				return JobStatusFailed, runErr.Error()
			}
			return JobStatusCompleted, ""
		},
		ReadOutput: func() string {
			mu.Lock()
			defer mu.Unlock()
			return output
		},
	}
}

// JobToolsPlugin binds the caller identity at mount time and providers at dispatch.
func JobToolsPlugin(owner JobOwner) func(*Context) error {
	return func(ctx *Context) error {
		if owner.ID == "" {
			return errors.New("job tools require a non-empty owner ID")
		}
		tools, ok := Use(ctx, ToolsKey)
		if !ok {
			return errors.New("job tools require the tools service")
		}
		scope := tools.Scope(owner.ID)
		withJobs := func(body func(*JobRegistry, map[string]any) (string, error)) func(context.Context, map[string]any) (string, error) {
			return func(_ context.Context, args map[string]any) (string, error) {
				jobs, ok := Use(ctx, JobsKey)
				if !ok {
					return "", errors.New("no provider mounted under 'jobs'")
				}
				return body(jobs, args)
			}
		}

		start := ToolDefinition{
			Name:        "shell_job",
			Description: "Run a command in the background and return its job ID.",
			Params: map[string]string{
				"command":  "the command line to run",
				"delivery": "'wakeup' for a completion notice or 'quiet' to poll with job_output",
			},
			Execute: withJobs(func(jobs *JobRegistry, args map[string]any) (string, error) {
				shell, ok := Use(ctx, ShellKey)
				if !ok {
					return "", errors.New("no provider mounted under 'shell'")
				}
				command, commandOK := args["command"].(string)
				delivery, deliveryOK := args["delivery"].(string)
				if !commandOK || !deliveryOK {
					return "", errors.New("command and delivery must be strings")
				}
				argv, err := SplitCommandLine(command)
				if err != nil {
					return "", err
				}
				id, err := jobs.Start("shell", command, owner, func() (JobRun, error) {
					return startShellJob(shell, argv), nil
				}, JobDelivery(delivery))
				if err != nil {
					return "", err
				}
				return "started " + id, nil
			}),
		}
		output := ToolDefinition{
			Name:              "job_output",
			Description:       "Read the status and output so far of one of your jobs.",
			Params:            map[string]string{"job_id": "the job's ID"},
			IsConcurrencySafe: true,
			Execute: withJobs(func(jobs *JobRegistry, args map[string]any) (string, error) {
				id, ok := args["job_id"].(string)
				if !ok {
					return "", errors.New("job_id must be a string")
				}
				snap, err := jobs.Output(id, owner.ID)
				if err != nil {
					return "", err
				}
				if snap.Output == "" {
					snap.Output = "(none)"
				}
				return fmt.Sprintf("%s; output: %s", snap.Status, snap.Output), nil
			}),
		}
		kill := ToolDefinition{
			Name:        "job_kill",
			Description: "Ask one of your jobs to stop and report its settled status.",
			Params:      map[string]string{"job_id": "the job's ID"},
			Execute: withJobs(func(jobs *JobRegistry, args map[string]any) (string, error) {
				id, ok := args["job_id"].(string)
				if !ok {
					return "", errors.New("job_id must be a string")
				}
				status, err := jobs.Kill(id, owner.ID)
				if err != nil {
					return "", err
				}
				return fmt.Sprintf("job %s: %s", id, status), nil
			}),
		}
		list := ToolDefinition{
			Name:              "job_list",
			Description:       "List your jobs, oldest first.",
			Params:            map[string]string{},
			IsConcurrencySafe: true,
			Execute: withJobs(func(jobs *JobRegistry, _ map[string]any) (string, error) {
				rows := jobs.ListFor(owner.ID)
				if len(rows) == 0 {
					return "(no jobs)", nil
				}
				lines := make([]string, len(rows))
				for i, row := range rows {
					lines[i] = fmt.Sprintf("%s [%s] %s: %s", row.ID, row.Kind, row.Label, row.Status)
				}
				return strings.Join(lines, "\n"), nil
			}),
		}
		for _, tool := range []ToolDefinition{start, output, kill, list} {
			undo, err := scope.Register(tool)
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
}
