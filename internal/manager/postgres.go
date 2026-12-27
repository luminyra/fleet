package manager

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/wake"
)

// Coordinator shares Fleet's database and its single-owner health check.
type Coordinator interface {
	Catalog() *cask.DB
	Healthy(context.Context) bool
}

type postgresCatalog struct {
	hub      Coordinator
	revision int64
	audit    *wake.Recorder
}

var ErrCatalogUnavailable = errors.New("Fleet catalog unavailable")

// The singleton survives deletion of the last agent. Its revision fences a
// stale writer even if ownership changes during a write.
func (p *postgresCatalog) load(ctx context.Context, dir string) (definitions, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	db := p.hub.Catalog()
	store, err := wake.NewSQL(db, wake.SQLConfig{Table: "fleet_wake_events"})
	if err != nil {
		return nil, err
	}
	p.audit, err = wake.New(store, wake.Options{})
	if err != nil {
		return nil, err
	}
	var result definitions
	err = db.Tx(ctx, func(ctx context.Context) error {
		if _, err := db.Exec(ctx, `CREATE TABLE IF NOT EXISTS fleet_agent_catalog (
			singleton boolean PRIMARY KEY CHECK (singleton),
			revision bigint NOT NULL,
			configs jsonb NOT NULL CHECK (jsonb_typeof(configs) = 'object')
		)`); err != nil {
			return err
		}
		if err := store.CreateTables(ctx); err != nil {
			return err
		}
		type snapshot struct {
			Revision int64
			Configs  cask.JSON[definitions]
		}
		row, err := db.Get[snapshot](ctx, `UPDATE fleet_agent_catalog SET revision = revision + 1 WHERE singleton RETURNING revision, configs`)
		if errors.Is(err, cask.ErrNotFound) {
			configs, err := readFile(dir)
			if err != nil {
				return errors.New("cannot import agents.json")
			}
			if _, err := db.Exec(ctx, `INSERT INTO fleet_agent_catalog VALUES (true, 1, @configs)`, cask.Args{"configs": cask.JSON[definitions]{V: configs}}); err != nil {
				return err
			}
			if len(configs) != 0 {
				if err := p.record(ctx, "", "import", wake.Success); err != nil {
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
			return ErrCatalogUnavailable
		}
		return result.validate()
	})
	if err != nil {
		return nil, errors.New("cannot initialize Fleet agent catalog or audit trail; check PostgreSQL and the initial agents.json")
	}
	return result, nil
}

func (p *postgresCatalog) save(ctx context.Context, id string, c *core.Config, exists bool) error {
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
			patch := cask.JSON[definitions]{V: definitions{id: *c}}
			_, err = db.Get[int64](ctx, update+"configs || CAST(@patch AS jsonb)"+condition, cask.Args{"patch": patch, "revision": p.revision})
		}
		if err != nil {
			return err
		}
		if !p.hub.Healthy(ctx) {
			return ErrCatalogUnavailable
		}
		return p.record(ctx, id, action, wake.Success)
	})
	if err != nil {
		return ErrCatalogUnavailable
	}
	p.revision++
	return nil
}

func (p *postgresCatalog) record(ctx context.Context, id, action string, outcome wake.Outcome) error {
	actor := wake.OriginFrom(ctx).Actor
	if actor.Kind == "" {
		actor = wake.SystemActor("fleet")
	}
	_, err := p.audit.Record(ctx, wake.Event{
		Stream: "fleet", Actor: actor, Action: "agent." + action, Outcome: outcome,
		Resource: wake.Resource{Type: "agent", ID: id},
	})
	return err
}

// Process commands cannot roll back with SQL. Preserve their actual result
// and never copy prompts, provider errors or session contents to the trail.
func (p *postgresCatalog) recordAction(ctx context.Context, id, action string, result error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	outcome := wake.Success
	if result != nil {
		outcome = wake.Failed
	}
	if err := p.record(ctx, id, action, outcome); err != nil {
		slog.ErrorContext(ctx, "Fleet action audit failed", "agent", id, "action", action)
	}
}
