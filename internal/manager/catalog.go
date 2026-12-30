package manager

import (
	"cmp"
	"context"
	"errors"
	"os"

	"github.com/luminyra/cask"
	"github.com/luminyra/fleet/internal/adapter/persistence"
	"github.com/luminyra/fleet/internal/adapter/persistence/migrations"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/fleet/internal/taskhistory"
)

// ErrMachineAssigned reports that a Berth machine ID is already assigned to another agent.
var ErrMachineAssigned = agent.ErrMachineAssigned

// New restores definitions and what operators asked for. No process is
// launched until an explicit action or Reconcile.
func New(dataDir string, start core.Start) (*Manager, error) {
	return Open(context.Background(), dataDir, start, nil)
}

// Open uses the hub's PostgreSQL session when configured. The first
// initialization imports the file without modifying it.
func Open(ctx context.Context, dataDir string, start core.Start, hub Coordinator) (*Manager, error) {
	if err := os.MkdirAll(dataDir, 0700); err != nil {
		return nil, err
	}
	m := &Manager{dir: dataDir, start: start, agents: make(map[string]*entry), batches: batchQueue{stopping: make(chan struct{})}}
	var configs agent.Definitions
	var historyDB *cask.DB
	if hub != nil {
		historyDB = hub.Catalog()
	}
	if historyDB != nil {
		m.pg = persistence.NewPostgresCatalog(hub)
	} else {
		var err error
		configs, err = persistence.ReadCatalogFile(dataDir)
		if err != nil {
			return nil, err
		}
		historyDB, err = persistence.OpenLocalHistoryDB(dataDir)
		if err != nil {
			return nil, err
		}
		m.localHistory = historyDB
	}
	err := migrations.Apply(ctx, historyDB)
	if err == nil {
		if m.pg != nil {
			configs, err = m.pg.Load(ctx, dataDir)
			m.audit = m.pg.Audit()
		} else {
			m.audit, err = persistence.NewAuditTrail(historyDB, "file")
			if err == nil {
				err = m.audit.CreateTables(ctx)
			}
		}
	}
	if err == nil {
		m.controls, err = persistence.OpenControls(ctx, historyDB, m.pg)
	}
	if err == nil {
		m.tasks, err = taskhistory.Open(ctx, historyDB, m.controls.Fence)
	}
	var unfinished []persistence.ResumableBatch
	if err == nil {
		m.batches.records, unfinished, err = m.controls.Recover(ctx)
	}
	var desired map[string]string
	if err == nil {
		desired, err = m.controls.LoadDesired(ctx)
	}
	if err != nil {
		if m.localHistory != nil {
			_ = m.localHistory.Close()
		}
		return nil, err
	}
	for id, c := range configs {
		m.agents[id] = &entry{ID: id, Config: fromDomainConfig(c), Status: agent.StatusStopped,
			Desired: cmp.Or(desired[id], agent.DesiredStopped), restarts: agent.AfterCoordinator()}
	}
	m.requeue(unfinished)
	return m, nil
}

func (m *Manager) Controls() *persistence.Controls { return m.controls }

// edited runs under mu and saveMu. It checks an edit against the other
// agents, and returns the whole next catalog for a file.
func (m *Manager) edited(id string, c *core.Config) (agent.Definitions, error) {
	if c != nil && c.BerthMachineID != "" {
		if !c.ValidBerthMachine() {
			return nil, errors.New("invalid Berth machine ID")
		}
		for other, a := range m.agents {
			if other != id && a.BerthMachineID == c.BerthMachineID {
				return nil, ErrMachineAssigned
			}
		}
	}
	if m.pg != nil {
		return nil, nil
	}
	configs := make(agent.Definitions, len(m.agents)+1)
	for k, a := range m.agents {
		configs[k] = toDomainConfig(a.Config)
	}
	if c == nil {
		delete(configs, id)
	} else {
		configs[id] = toDomainConfig(*c)
	}
	return configs, nil
}

// save atomically publishes the next catalog before live state changes.
// Config is deliberately the only persisted field, excluding conversation data.
func (m *Manager) save(ctx context.Context, id string, c *core.Config, exists bool, next agent.Definitions) error {
	if m.pg != nil {
		var dc *agent.Config
		if c != nil {
			v := toDomainConfig(*c)
			dc = &v
		}
		return m.pg.Save(ctx, id, dc, exists)
	}
	err := persistence.WriteCatalogFile(m.dir, next)
	action := "create"
	if c == nil {
		action = "delete"
	} else if exists {
		action = "update"
	}
	m.audit.RecordAction(ctx, id, action, err)
	return err
}

func toDomainConfig(c core.Config) agent.Config {
	return agent.Config{
		BerthMachineID: c.BerthMachineID,
		Node:           c.Node,
		Template:       c.Template,
		Name:           c.Name,
		Model:          c.Model,
		Workspace:      c.Workspace,
	}
}

func fromDomainConfig(c agent.Config) core.Config {
	return core.Config{
		BerthMachineID: c.BerthMachineID,
		Node:           c.Node,
		Template:       c.Template,
		Name:           c.Name,
		Model:          c.Model,
		Workspace:      c.Workspace,
	}
}

func (m *Manager) RecordNodeAction(ctx context.Context, id, action string, result error) {
	if m != nil && m.audit != nil {
		m.audit.RecordOperation(ctx, "node", id, action, result)
	}
}

// QueryAudit reads only operations recorded for this Fleet coordinator.
func (m *Manager) QueryAudit(ctx context.Context, query agent.AuditQuery) (agent.AuditPage, error) {
	return m.audit.Query(ctx, query)
}
