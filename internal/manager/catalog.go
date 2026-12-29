package manager

import (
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

// New restores only definitions. No process is launched until an explicit action.
func New(dataDir string, start core.Start) (*Manager, error) {
	return Open(context.Background(), dataDir, start, nil)
}

// Open uses the hub's PostgreSQL session when configured. The first
// initialization imports the file without modifying it.
func Open(ctx context.Context, dataDir string, start core.Start, hub Coordinator) (*Manager, error) {
	if err := os.MkdirAll(dataDir, 0700); err != nil {
		return nil, err
	}
	m := &Manager{dir: dataDir, start: start, agents: make(map[string]*entry)}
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
		m.tasks, err = taskhistory.Open(ctx, historyDB)
	}
	if err == nil {
		m.controls, err = persistence.OpenControls(ctx, historyDB, m.pg)
	}
	if err == nil {
		m.batches.records, err = m.controls.Recover(ctx)
	}
	if err != nil {
		if m.localHistory != nil {
			_ = m.localHistory.Close()
		}
		return nil, err
	}
	for id, c := range configs {
		m.agents[id] = &entry{ID: id, Config: fromDomainConfig(c), Status: agent.StatusStopped}
	}
	return m, nil
}

func (m *Manager) Controls() *persistence.Controls { return m.controls }

// save atomically publishes the next catalog before changing live state.
// Config is deliberately the only persisted field, excluding conversation data.
func (m *Manager) save(ctx context.Context, id string, c *core.Config) error {
	if c != nil && c.BerthMachineID != "" {
		if !c.ValidBerthMachine() {
			return errors.New("invalid Berth machine ID")
		}
		for other, a := range m.agents {
			if other != id && a.BerthMachineID == c.BerthMachineID {
				return ErrMachineAssigned
			}
		}
	}
	if m.pg != nil {
		var dc *agent.Config
		if c != nil {
			v := toDomainConfig(*c)
			dc = &v
		}
		return m.pg.Save(ctx, id, dc, m.agents[id] != nil)
	}
	configs := make(agent.Definitions, len(m.agents))
	for k, a := range m.agents {
		configs[k] = toDomainConfig(a.Config)
	}
	if c == nil {
		delete(configs, id)
	} else {
		configs[id] = toDomainConfig(*c)
	}
	err := persistence.WriteCatalogFile(m.dir, configs)
	action := "create"
	if c == nil {
		action = "delete"
	} else if m.agents[id] != nil {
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
