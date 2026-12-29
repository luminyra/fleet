package agents

import (
	"context"

	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/fleet/internal/domain/task"
)

// Queries provides direct, lightweight read-only operations against Fleet's
// supervisor, coordinator placement info, scheduler views, and tug snapshot.
// Reads are intentionally not wrapped in writ.Query.
type Queries struct {
	Supervisor   Supervisor
	Policy       Policy
	Scheduler    SchedulerReader
	TugSource    TugReader
	History      HistoryReader
	ControlPlane func() agent.ControlPlane
}

// HistoryReader returns retained metadata for this Fleet instance, including deleted agents.
type HistoryReader interface {
	TaskHistory(context.Context, task.Query) (task.Page, error)
	QueryAudit(context.Context, agent.AuditQuery) (agent.AuditPage, error)
}

func (q Queries) Tasks(ctx context.Context, filter task.Query) (task.Page, error) {
	if q.History == nil {
		return task.Page{}, agent.ErrCatalogUnavailable
	}
	return q.History.TaskHistory(ctx, filter)
}

func (q Queries) Audit(ctx context.Context, filter agent.AuditQuery) (agent.AuditPage, error) {
	if q.History == nil {
		return agent.AuditPage{}, agent.ErrCatalogUnavailable
	}
	return q.History.QueryAudit(ctx, filter)
}

// ListAgents returns the legacy full sorted list of agents with latest sample.
func (q Queries) ListAgents() []agent.Agent {
	return q.Supervisor.List()
}

// PageAgents validates pagination parameters and returns a filtered page with
// catalog-wide summary metrics.
func (q Queries) PageAgents(req agent.PageRequest) (agent.Page, error) {
	if err := req.Validate(); err != nil {
		return agent.Page{}, err
	}
	return q.Supervisor.Page(req), nil
}

// GetAgent returns the full snapshot (including events and samples) of one agent.
func (q Queries) GetAgent(id string) (agent.Agent, error) {
	return q.Supervisor.Get(id)
}

// Info returns the coordinator's storage mode, workspace root, allowlists, and
// currently known remote workers.
func (q Queries) Info() agent.Info {
	nodes := []agent.Node{}
	if q.Policy != nil {
		if list, ok := q.Policy.Nodes(); ok {
			nodes = append(nodes, list...)
		}
	}
	storage := "memory"
	var root string
	var models, templates []string
	if q.Policy != nil {
		if s := q.Policy.Storage(); s != "" {
			storage = s
		}
		root = q.Policy.Root()
		models = q.Policy.Models()
		templates = append([]string{}, q.Policy.Templates()...)
	}
	info := agent.Info{
		Storage:   storage,
		Root:      root,
		Models:    models,
		Nodes:     nodes,
		Templates: templates,
	}
	if q.ControlPlane != nil {
		state := q.ControlPlane()
		info.ControlPlane = &state
	}
	return info
}

// MetricsSnapshot returns the current worker nodes and agents for metrics rendering.
func (q Queries) MetricsSnapshot() agent.MetricsSnapshot {
	var nodes []agent.Node
	if q.Policy != nil {
		if list, ok := q.Policy.Nodes(); ok {
			nodes = list
		}
	}
	return agent.MetricsSnapshot{
		Nodes:  nodes,
		Agents: q.Supervisor.List(),
	}
}

// Crew returns the remote scheduler's Crew snapshot, or a disabled empty view
// when running in local mode.
func (q Queries) Crew(ctx context.Context) (agent.CrewSnapshot, error) {
	if q.Scheduler == nil {
		return agent.CrewSnapshot{Executors: []agent.Executor{}, Commands: []agent.CrewCommand{}}, nil
	}
	snap, err := q.Scheduler.Crew(ctx)
	if err != nil {
		return agent.CrewSnapshot{}, agent.ErrCrewUnavailable
	}
	return snap, nil
}

// Tide returns the remote scheduler's Tide transition view, or a disabled empty
// view when running in local mode.
func (q Queries) Tide() agent.TideSnapshot {
	if q.Scheduler == nil {
		return agent.TideSnapshot{Transitions: []agent.Transition{}}
	}
	return q.Scheduler.Tide()
}

// TugEnabled reports whether the operator configured a local tug snapshot path.
func (q Queries) TugEnabled() bool {
	return q.TugSource != nil && q.TugSource.Enabled()
}

// Tug reads and validates the local tug service snapshot.
func (q Queries) Tug() (agent.TugSnapshot, error) {
	if q.TugSource == nil || !q.TugSource.Enabled() {
		return agent.TugSnapshot{}, agent.ErrTugUnavailable
	}
	return q.TugSource.Snapshot()
}
