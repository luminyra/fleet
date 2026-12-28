package runtime

import (
	"context"

	"github.com/luminyra/fleet/internal/application/agents"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/domain/agent"
)

var _ agents.SchedulerReader = (*Scheduler)(nil)

// SchedulerSource matches the read-only scheduler surface exposed by *cluster.Hub.
type SchedulerSource interface {
	Crew(context.Context) (core.CrewSnapshot, error)
	Tide() core.TideSnapshot
}

// Scheduler adapts a dynamic SchedulerSource to agents.SchedulerReader.
type Scheduler struct {
	Source func() SchedulerSource
}

func (s Scheduler) Crew(ctx context.Context) (agent.CrewSnapshot, error) {
	if s.Source == nil || s.Source() == nil {
		return agent.CrewSnapshot{Executors: []agent.Executor{}, Commands: []agent.CrewCommand{}}, nil
	}
	snap, err := s.Source().Crew(ctx)
	if err != nil {
		return agent.CrewSnapshot{}, err
	}
	executors := make([]agent.Executor, len(snap.Executors))
	for i, e := range snap.Executors {
		executors[i] = agent.Executor{
			ID:         e.ID,
			Generation: e.Generation,
			Online:     e.Online,
			Draining:   e.Draining,
			Seen:       e.Seen,
		}
	}
	commands := make([]agent.CrewCommand, len(snap.Commands))
	for i, c := range snap.Commands {
		commands[i] = agent.CrewCommand{
			ID:       c.ID,
			Executor: c.Executor,
			State:    c.State,
			Delivery: c.Delivery,
			Attempts: c.Attempts,
			Updated:  c.Updated,
		}
	}
	return agent.CrewSnapshot{
		Enabled:   snap.Enabled,
		Executors: executors,
		Commands:  commands,
		More:      snap.More,
	}, nil
}

func (s Scheduler) Tide() agent.TideSnapshot {
	if s.Source == nil || s.Source() == nil {
		return agent.TideSnapshot{Transitions: []agent.Transition{}}
	}
	snap := s.Source().Tide()
	transitions := make([]agent.Transition, len(snap.Transitions))
	for i, t := range snap.Transitions {
		transitions[i] = agent.Transition{
			ID:      t.ID,
			Kind:    t.Kind,
			Event:   t.Event,
			From:    t.From,
			To:      t.To,
			Trigger: t.Trigger,
			Version: t.Version,
			Time:    t.Time,
		}
	}
	return agent.TideSnapshot{
		Enabled:      snap.Enabled,
		LeaseSeconds: snap.LeaseSeconds,
		SweepSeconds: snap.SweepSeconds,
		Transitions:  transitions,
	}
}
