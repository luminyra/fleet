package jobs

import (
	"context"
	"log/slog"
	"slices"
	"sync"

	"github.com/luminyra/fleet/internal/domain/job"
	"github.com/luminyra/writ"
)

// Commands holds all write use cases of the job control plane as typed
// writ.Command handlers wrapped with shared logging and validation layers.
type Commands struct {
	Engine Engine
	Logger *slog.Logger
	Layers []writ.Layer

	once sync.Once
	cmd  commandSet
}

type commandSet struct {
	createJob writ.Command[CreateJobCmd, CreateJobResult]
	cancelJob writ.Command[CancelJobCmd, CancelJobResult]
}

func (c *Commands) init() *commandSet {
	c.once.Do(func() {
		base := make([]writ.Layer, 0, len(c.Layers)+2)
		base = append(base, c.Layers...)
		base = append(base,
			writ.Log(c.Logger, writ.RefusedWhen(job.IsRefusal)),
			writ.Validate(),
		)
		layers := func(extra ...writ.Layer) []writ.Layer {
			return append(slices.Clone(base), extra...)
		}
		c.cmd = commandSet{
			createJob: writ.NewCommand("jobs.CreateJob", createJobHandler{c}, layers()...),
			cancelJob: writ.NewCommand("jobs.CancelJob", cancelJobHandler{c}, layers()...),
		}
	})
	return &c.cmd
}

// CreateJobCmd submits an idempotent one-shot sandbox job within Grant's scope.
type CreateJobCmd struct {
	Grant      job.Grant
	RequestKey string
	Prompt     string
	// User is the caller's opaque ID of the person the job is for, or empty.
	User string
}

// Validate checks requestKey, prompt and user domain invariants.
func (cmd CreateJobCmd) Validate() error {
	return job.ValidateRequest(cmd.RequestKey, cmd.Prompt, cmd.User)
}

// CreateJobResult carries the job state and whether a new execution was started.
type CreateJobResult struct {
	Job     job.Job
	Created bool
}

// CreateJob executes the jobs.CreateJob command.
func (c *Commands) CreateJob(ctx context.Context, cmd CreateJobCmd) (CreateJobResult, error) {
	return c.init().createJob.Handle(ctx, cmd)
}

type createJobHandler struct{ c *Commands }

func (h createJobHandler) Handle(ctx context.Context, cmd CreateJobCmd) (CreateJobResult, error) {
	j, created, err := h.c.Engine.Submit(ctx, cmd.Grant, cmd.RequestKey, cmd.Prompt, cmd.User)
	if err != nil {
		return CreateJobResult{}, err
	}
	return CreateJobResult{Job: j, Created: created}, nil
}

// CancelJobCmd requests cancellation of an active job within Grant's scope.
type CancelJobCmd struct {
	Grant job.Grant
	ID    string
}

// Validate ensures the job identifier is canonical hex.
func (cmd CancelJobCmd) Validate() error {
	if !job.ValidID(cmd.ID) {
		return job.ErrNotFound
	}
	return nil
}

// CancelJobResult carries the job state and whether cancellation is in progress.
type CancelJobResult struct {
	Job        job.Job
	Cancelling bool
}

// CancelJob executes the jobs.CancelJob command.
func (c *Commands) CancelJob(ctx context.Context, cmd CancelJobCmd) (CancelJobResult, error) {
	return c.init().cancelJob.Handle(ctx, cmd)
}

type cancelJobHandler struct{ c *Commands }

func (h cancelJobHandler) Handle(ctx context.Context, cmd CancelJobCmd) (CancelJobResult, error) {
	j, cancelling, err := h.c.Engine.Cancel(ctx, cmd.Grant, cmd.ID)
	if err != nil {
		return CancelJobResult{}, err
	}
	return CancelJobResult{Job: j, Cancelling: cancelling}, nil
}
