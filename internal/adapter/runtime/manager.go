// Package runtime provides thin outbound adapters bridging Fleet's existing
// supervisor, cluster scheduler, local filesystem policy, and tug snapshot
// reader to application ports.
package runtime

import (
	"context"

	atoll "github.com/luminyra/atoll/sdk/go"
	"github.com/luminyra/fleet/internal/application/agents"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/fleet/internal/manager"
)

var _ agents.Supervisor = (*Supervisor)(nil)

// Supervisor adapts *manager.Manager to the application's agents.Supervisor port.
type Supervisor struct {
	Manager func() *manager.Manager
}

func (s Supervisor) mgr() *manager.Manager {
	if s.Manager == nil {
		return nil
	}
	return s.Manager()
}

func (s Supervisor) List() []agent.Agent {
	return ToDomainAgents(s.mgr().List())
}

func (s Supervisor) Page(req agent.PageRequest) agent.Page {
	p := s.mgr().Page(req)
	return agent.Page{
		AssignedNode: req.AssignedNode,
		Status:       p.Status,
		Items:        ToDomainAgents(p.Items),
		Total:        p.Total,
		Summary: agent.Summary{
			Total:               p.Summary.Total,
			Online:              p.Summary.Online,
			Busy:                p.Summary.Busy,
			Failed:              p.Summary.Failed,
			FailedNames:         p.Summary.FailedNames,
			ProcessSamples:      p.Summary.ProcessSamples,
			ProcessCPU:          p.Summary.ProcessCPU,
			ProcessRSS:          p.Summary.ProcessRSS,
			Containers:          p.Summary.Containers,
			ContainerSamples:    p.Summary.ContainerSamples,
			ContainerCPUPending: p.Summary.ContainerCPUPending,
			ContainerCPU:        p.Summary.ContainerCPU,
			ContainerMemory:     p.Summary.ContainerMemory,
		},
	}
}

func (s Supervisor) Get(id string) (agent.Agent, error) {
	a, err := s.mgr().Get(id)
	if err != nil {
		return agent.Agent{}, err
	}
	return ToDomainAgent(a), nil
}

func (s Supervisor) Create(ctx context.Context, cfg agent.Config) (agent.Agent, error) {
	a, err := s.mgr().CreateContext(ctx, ToCoreConfig(cfg))
	if err != nil {
		return agent.Agent{}, err
	}
	return ToDomainAgent(a), nil
}

func (s Supervisor) Update(ctx context.Context, id string, cfg agent.Config) (agent.Agent, error) {
	a, err := s.mgr().UpdateContext(ctx, id, ToCoreConfig(cfg))
	if err != nil {
		return agent.Agent{}, err
	}
	return ToDomainAgent(a), nil
}

func (s Supervisor) Delete(ctx context.Context, id string) error {
	return s.mgr().DeleteContext(ctx, id)
}

func (s Supervisor) Action(ctx context.Context, id, action, text string) error {
	return s.mgr().ActionContext(ctx, id, action, text)
}

// ToCoreConfig converts a domain agent.Config to core.Config.
func ToCoreConfig(c agent.Config) core.Config {
	return core.Config{
		BerthMachineID: c.BerthMachineID,
		Node:           c.Node,
		Template:       c.Template,
		Name:           c.Name,
		Model:          c.Model,
		Workspace:      c.Workspace,
	}
}

// ToDomainConfig converts a core.Config to domain agent.Config.
func ToDomainConfig(c core.Config) agent.Config {
	return agent.Config{
		BerthMachineID: c.BerthMachineID,
		Node:           c.Node,
		Template:       c.Template,
		Name:           c.Name,
		Model:          c.Model,
		Workspace:      c.Workspace,
	}
}

// ToDomainAgent converts a core.Agent snapshot into a pure domain agent.Agent.
func ToDomainAgent(a core.Agent) agent.Agent {
	out := agent.Agent{
		AssignedNode: a.AssignedNode,
		SandboxID:    a.SandboxID,
		Config:       ToDomainConfig(a.Config),
		ID:           a.ID,
		Status:       a.Status,
		PID:          a.PID,
		Session:      a.Session,
		StartedAt:    a.StartedAt,
		Desired:      a.Desired,
		Recovery:     a.Recovery,
	}
	if len(a.Events) > 0 {
		out.Events = make([]agent.Event, len(a.Events))
		for i, e := range a.Events {
			out.Events[i] = agent.Event{
				AssignedNode: e.AssignedNode,
				SandboxID:    e.SandboxID,
				At:           e.At,
				Type:         e.Type,
				Text:         e.Text,
				Session:      e.Session,
				Input:        e.Input,
				Output:       e.Output,
			}
		}
	}
	if len(a.Samples) > 0 {
		out.Samples = make([]agent.Sample, len(a.Samples))
		for i, s := range a.Samples {
			out.Samples[i] = agent.Sample{
				Container: toDomainContainer(s.Container),
				At:        s.At,
				CPU:       s.CPU,
				RSS:       s.RSS,
				Processes: s.Processes,
			}
		}
	}
	return out
}

// ToDomainAgents converts a slice of core.Agent snapshots preserving non-nil empty slices.
func ToDomainAgents(list []core.Agent) []agent.Agent {
	out := make([]agent.Agent, len(list))
	for i, a := range list {
		out[i] = ToDomainAgent(a)
	}
	return out
}

// ToDomainNodes converts core.Node slices to domain agent.Node slices.
func ToDomainNodes(list []core.Node) []agent.Node {
	out := make([]agent.Node, len(list))
	for i, n := range list {
		out[i] = agent.Node{
			Shared: n.Shared, MaxRuns: n.MaxRuns, Admission: n.Admission,
			BerthBindings: n.BerthBindings,
			ID:            n.ID,
			Online:        n.Online,
			Active:        n.Active,
			Capacity:      n.Capacity,
			Models:        n.Models,
			Templates:     n.Templates,
			LastSeen:      n.LastSeen,
		}
	}
	return out
}

func toDomainContainer(c *atoll.Stats) *agent.ContainerStats {
	if c == nil {
		return nil
	}
	return &agent.ContainerStats{
		At:          c.At,
		CPU:         c.CPU,
		CPULimit:    c.CPULimit,
		Memory:      c.Memory,
		MemoryLimit: c.MemoryLimit,
		PIDs:        c.PIDs,
		ReadBytes:   c.ReadBytes,
		WriteBytes:  c.WriteBytes,
	}
}
