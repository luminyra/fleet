package persistence

import (
	"context"
	"errors"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/fleet/internal/application/agents"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/wake"
)

var _ agents.CatalogStore = (*PostgresCatalog)(nil)

// Coordinator shares Fleet's database and its single-owner health check.
type Coordinator interface {
	Catalog() *cask.DB
	Healthy(context.Context) bool
}

// PostgresCatalog persists Fleet's singleton agent catalog in PostgreSQL with
// revision fencing and transactional Wake audit recording.
type PostgresCatalog struct {
	hub      Coordinator
	revision int64
	audit    *AuditTrail
}

// NewPostgresCatalog constructs a PostgreSQL + Wake catalog adapter bound to hub.
func NewPostgresCatalog(hub Coordinator) *PostgresCatalog {
	return &PostgresCatalog{hub: hub}
}

// Healthy reports whether the single-owner coordinator lock is still held.
func (p *PostgresCatalog) Healthy(ctx context.Context) bool {
	return p.hub.Healthy(ctx)
}

// Load initializes the catalog and Wake audit tables, advances the fencing
// revision, and imports agents.json once on first startup.
//
// The singleton survives deletion of the last agent. Its revision fences a
// stale writer even if ownership changes during a write.
func (p *PostgresCatalog) Load(ctx context.Context, dir string) (agent.Definitions, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	db := p.hub.Catalog()
	var err error
	p.audit, err = NewAuditTrail(db, "postgres")
	if err != nil {
		return nil, err
	}
	var result agent.Definitions
	err = db.Tx(ctx, func(ctx context.Context) error {
		if _, err := db.Exec(ctx, `CREATE TABLE IF NOT EXISTS fleet_agent_catalog (
			singleton boolean PRIMARY KEY CHECK (singleton),
			revision bigint NOT NULL,
			configs jsonb NOT NULL CHECK (jsonb_typeof(configs) = 'object')
		)`); err != nil {
			return err
		}
		if err := p.audit.CreateTables(ctx); err != nil {
			return err
		}
		type snapshot struct {
			Revision int64
			Configs  cask.JSON[agent.Definitions]
		}
		row, err := db.Get[snapshot](ctx, `UPDATE fleet_agent_catalog SET revision = revision + 1 WHERE singleton RETURNING revision, configs`)
		if errors.Is(err, cask.ErrNotFound) {
			configs, err := ReadCatalogFile(dir)
			if err != nil {
				return errors.New("cannot import agents.json")
			}
			if _, err := db.Exec(ctx, `INSERT INTO fleet_agent_catalog VALUES (true, 1, @configs)`, cask.Args{"configs": cask.JSON[agent.Definitions]{V: configs}}); err != nil {
				return err
			}
			if len(configs) != 0 {
				if err := p.audit.record(ctx, "", "import", wake.Success); err != nil {
					return err
				}
			}
			p.revision, result = 1, configs
		} else if err != nil {
			return err
		} else {
			p.revision, result = row.Revision, row.Configs.V
		}
		if !p.hub.Healthy(ctx) {
			return agent.ErrCatalogUnavailable
		}
		return result.Validate()
	})
	if err != nil {
		return nil, errors.New("cannot initialize Fleet agent catalog or audit trail; check PostgreSQL and the initial agents.json")
	}
	return result, nil
}

// Save atomically persists a catalog create, update, or delete alongside its
// Wake audit record under optimistic revision fencing.
func (p *PostgresCatalog) Save(ctx context.Context, id string, c *agent.Config, exists bool) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	action := "create"
	if exists {
		action = "update"
	}
	db := p.hub.Catalog()
	err := db.Tx(ctx, func(ctx context.Context) error {
		const update = "UPDATE fleet_agent_catalog SET revision = revision + 1, configs = "
		const condition = " WHERE singleton AND revision = @revision RETURNING revision"
		var err error
		if c == nil {
			action = "delete"
			_, err = db.Get[int64](ctx, update+"configs - CAST(@id AS text)"+condition, cask.Args{"id": id, "revision": p.revision})
		} else {
			patch := cask.JSON[agent.Definitions]{V: agent.Definitions{id: *c}}
			_, err = db.Get[int64](ctx, update+"configs || CAST(@patch AS jsonb)"+condition, cask.Args{"patch": patch, "revision": p.revision})
		}
		if err != nil {
			return err
		}
		if !p.hub.Healthy(ctx) {
			return agent.ErrCatalogUnavailable
		}
		return p.audit.record(ctx, id, action, wake.Success)
	})
	if err != nil {
		return agent.ErrCatalogUnavailable
	}
	p.revision++
	return nil
}

// Audit returns the initialized read and write audit adapter.
func (p *PostgresCatalog) Audit() *AuditTrail { return p.audit }

func (p *PostgresCatalog) RecordAction(ctx context.Context, id, action string, result error) {
	p.audit.RecordAction(ctx, id, action, result)
}
