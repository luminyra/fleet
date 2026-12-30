package manager

import (
	"slices"
	"strings"
	"time"

	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/domain/agent"
)

type AgentPage struct {
	Status  string       `json:"status,omitempty"`
	Items   []core.Agent `json:"items"`
	Total   int          `json:"total"`
	Summary AgentSummary `json:"summary"`
}

type AgentSummary struct {
	Total               int      `json:"total"`
	Online              int      `json:"online"`
	Busy                int      `json:"busy"`
	Failed              int      `json:"failed"`
	FailedNames         []string `json:"failedNames"`
	ProcessSamples      int      `json:"processSamples"`
	ProcessCPU          float64  `json:"processCpu"`
	ProcessRSS          int64    `json:"processRss"`
	Containers          int      `json:"containers"`
	ContainerSamples    int      `json:"containerSamples"`
	ContainerCPUPending bool     `json:"containerCpuPending"`
	ContainerCPU        float64  `json:"containerCpu"`
	ContainerMemory     int64    `json:"containerMemory"`
}

func (s *AgentSummary) add(a *core.Agent, now time.Time) {
	s.Total++
	if a.Status == "failed" {
		s.Failed++
		idx, _ := slices.BinarySearch(s.FailedNames, a.Name)
		if idx < 3 {
			s.FailedNames = slices.Insert(s.FailedNames, idx, a.Name)
			s.FailedNames = s.FailedNames[:min(3, len(s.FailedNames))]
		}
	}
	if a.PID <= 0 {
		return
	}
	s.Online++
	if a.Status == "busy" {
		s.Busy++
	}
	if a.Template != "" {
		s.Containers++
	}
	if len(a.Samples) == 0 {
		return
	}
	last := a.Samples[len(a.Samples)-1]
	if now.Sub(last.At).Abs() <= 12*time.Second {
		s.ProcessSamples++
		s.ProcessCPU += last.CPU
		s.ProcessRSS += last.RSS
	}
	c := last.Container
	if a.Template == "" || c == nil || now.Sub(c.At).Abs() > 15*time.Second {
		return
	}
	s.ContainerSamples++
	s.ContainerMemory += c.Memory
	if c.CPU == nil {
		s.ContainerCPUPending = true
	} else {
		s.ContainerCPU += *c.CPU
	}
}

var statusLabels = map[string]string{"stopped": "已停止", "starting": "启动中", "running": "运行中", "busy": "执行中", "stopping": "停止中", "failed": "异常"}

func matches(a *core.Agent, q string) bool {
	if q == "" {
		return true
	}
	node := a.Node
	switch node {
	case "", "local":
		node = "本机 local"
	case "auto":
		node = "自动调度 automatic"
	}
	for _, value := range []string{a.ID, a.Name, a.Model, a.Workspace, a.Status, statusLabels[a.Status], node, a.AssignedNode, a.Template, a.SandboxID} {
		if strings.Contains(strings.ToLower(value), q) {
			return true
		}
	}
	return false
}

func inScope(a *core.Agent, node, status, q string) bool {
	return (node == "" || a.AssignedNode == node) && (status == "" || a.Status == status) && matches(a, q)
}

// Page scans the authoritative in-memory supervisor catalog, then snapshots only
// the requested rows. The summary always describes the entire catalog.
func (m *Manager) Page(req agent.PageRequest) AgentPage {
	status, offset, limit := req.Status, req.Offset, req.Limit
	q := strings.ToLower(strings.TrimSpace(req.Query))
	m.mu.Lock()
	defer m.mu.Unlock()
	p := AgentPage{Status: status, Items: []core.Agent{}, Summary: AgentSummary{FailedNames: []string{}}}
	now := time.Now()
	var rows []*entry
	for _, a := range m.agents {
		p.Summary.add(&a.Agent, now)
		if inScope(&a.Agent, req.AssignedNode, status, q) {
			rows = append(rows, a)
		}
	}
	p.Total = len(rows)
	if offset >= len(rows) {
		return p
	}
	slices.SortFunc(rows, func(a, b *entry) int { return compareAgent(&a.Agent, &b.Agent) })
	for _, a := range rows[offset : offset+min(limit, len(rows)-offset)] {
		p.Items = append(p.Items, listItem(a.view()))
	}
	return p
}
