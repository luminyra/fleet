package manager

import (
	"slices"
	"testing"
	"time"

	atoll "github.com/luminyra/atoll/sdk/go"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/domain/agent"
)

func TestPageSummaryAndSelection(t *testing.T) {
	now := time.Now()
	m := &Manager{agents: map[string]*entry{}}
	for _, id := range []string{"C", "B", "A", "Z"} {
		m.agents[id] = &entry{ID: id, Name: id, Status: "failed"}
	}
	m.agents["worker"] = &entry{ID: "worker", Name: "A", Template: "python", Node: "auto", AssignedNode: "east", SandboxID: "sandbox-id", PID: 3, Status: "busy", Events: []core.Event{{}}, Samples: []core.Sample{{}, {At: now, CPU: 4, RSS: 8, Container: &atoll.Stats{At: now, Memory: 12}}}}
	m.agents["stale"] = &entry{ID: "stale", PID: 2, Samples: []core.Sample{{At: now.Add(-13 * time.Second), RSS: 80}}}
	for _, q := range []string{"执行中", "AUTO", "python", "EAST", "sandbox-id"} {
		p := m.Page(agent.PageRequest{Query: q, Limit: 1})
		s := p.Summary
		if p.Total != 1 || len(p.Items) != 1 || p.Items[0].ID != "worker" || len(p.Items[0].Samples) != 1 || len(p.Items[0].Events) != 0 {
			t.Fatal(q, p)
		}
		if s.Total != 6 || s.Online != 2 || s.Busy != 1 || s.Failed != 4 || !slices.Equal(s.FailedNames, []string{"A", "B", "C"}) || s.ProcessSamples != 1 || s.ProcessCPU != 4 || s.ProcessRSS != 8 || s.Containers != 1 || s.ContainerSamples != 1 || !s.ContainerCPUPending || s.ContainerMemory != 12 {
			t.Fatal(s)
		}
	}
	// Only an exact live assignment counts, even when a similar ID sorts first.
	m.agents["A"].AssignedNode = "east-2"
	if p := m.Page(agent.PageRequest{AssignedNode: "east", Limit: 1}); p.Total != 1 || len(p.Items) != 1 || p.Items[0].ID != "worker" || p.Summary.Total != 6 {
		t.Fatal(p)
	}
	m.agents["A"].AssignedNode = ""
	// Equal names use the ID as a deterministic tiebreaker.
	if p := m.Page(agent.PageRequest{Query: "east", Status: "failed", Limit: 1}); p.Total != 0 || p.Summary.Total != 6 {
		t.Fatal(p)
	}
	m.agents["A"].Name, m.agents["worker"].Name = "Twins", "Twins"
	if p := m.Page(agent.PageRequest{Query: "Twins", Limit: 2}); p.Items[0].ID != "A" || p.Items[1].ID != "worker" {
		t.Fatal(p)
	}
}
