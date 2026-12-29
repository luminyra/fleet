package persistence

import (
	"context"
	"crypto/rand"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/codec/json"
	"github.com/luminyra/fleet/internal/domain/agent"
)

// Controls shares the history database. A new coordinator fences stale
// writers before it reads policies or recovers interrupted commands.
type Controls struct {
	db    *cask.DB
	owner string
	pg    *PostgresCatalog
}

func OpenControls(ctx context.Context, db *cask.DB, pg *PostgresCatalog) (*Controls, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	s := &Controls{db, rand.Text(), pg}
	err := db.Tx(ctx, func(ctx context.Context) error {
		for _, stmt := range []string{
			`CREATE TABLE IF NOT EXISTS fleet_control_owner (singleton integer PRIMARY KEY, owner text NOT NULL)`,
			`CREATE TABLE IF NOT EXISTS fleet_worker_policy (node text PRIMARY KEY, paused boolean NOT NULL, cap integer NOT NULL CHECK (cap BETWEEN 0 AND 1024))`,
			`CREATE TABLE IF NOT EXISTS fleet_batches (id text PRIMARY KEY, payload text NOT NULL)`,
		} {
			if _, err := db.Exec(ctx, stmt); err != nil {
				return err
			}
		}
		_, err := db.Exec(ctx, `INSERT INTO fleet_control_owner VALUES (1,@owner) ON CONFLICT(singleton) DO UPDATE SET owner=excluded.owner`, cask.Args{"owner": s.owner})
		if err == nil && pg != nil && !pg.Healthy(ctx) {
			return agent.ErrCatalogUnavailable
		}
		return err
	})
	return s, err
}

func (s *Controls) write(ctx context.Context, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if s.pg != nil && !s.pg.Healthy(ctx) {
		return agent.ErrCatalogUnavailable
	}
	return s.db.Tx(ctx, func(ctx context.Context) error {
		res, err := s.db.Exec(ctx, `UPDATE fleet_control_owner SET owner=@owner WHERE singleton=1 AND owner=@owner`, cask.Args{"owner": s.owner})
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return agent.ErrCatalogUnavailable
		}
		return fn(ctx)
	})
}

func (s *Controls) LoadPolicies(ctx context.Context) (map[string]agent.Admission, error) {
	type policy struct {
		Node   string
		Paused bool
		Cap    int
	}
	rows, err := s.db.List[policy](ctx, `SELECT node,paused,cap FROM fleet_worker_policy`)
	if err != nil {
		return nil, err
	}
	out := make(map[string]agent.Admission, len(rows))
	for _, r := range rows {
		out[r.Node] = agent.Admission{Paused: r.Paused, Limit: r.Cap}
	}
	return out, nil
}

func (s *Controls) SavePolicy(ctx context.Context, id string, state agent.Admission) error {
	return s.write(ctx, func(ctx context.Context) error {
		_, err := s.db.Exec(ctx, `INSERT INTO fleet_worker_policy (node,paused,cap) VALUES (@node,@paused,@cap) ON CONFLICT(node) DO UPDATE SET paused=excluded.paused,cap=excluded.cap`, cask.Args{"node": id, "paused": state.Paused, "cap": state.Limit})
		return err
	})
}

func (s *Controls) SaveBatch(ctx context.Context, r agent.BatchRecord) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return s.write(ctx, func(ctx context.Context) error {
		_, err := s.db.Exec(ctx, `INSERT INTO fleet_batches(id,payload) VALUES (@id,@payload) ON CONFLICT(id) DO UPDATE SET payload=excluded.payload`, cask.Args{"id": r.Batch.ID, "payload": string(data)})
		if err == nil && r.Batch.Status == "queued" {
			_, err = s.db.Exec(ctx, `DELETE FROM fleet_batches WHERE id NOT IN (SELECT id FROM fleet_batches ORDER BY id DESC LIMIT @n)`, cask.Args{"n": agent.BatchHistory})
		}
		return err
	})
}

func (s *Controls) Recover(ctx context.Context) ([]agent.BatchRecord, error) {
	type row struct{ Payload string }
	rows, err := s.db.List[row](ctx, `SELECT payload FROM fleet_batches ORDER BY id DESC LIMIT @n`, cask.Args{"n": agent.BatchHistory})
	if err != nil {
		return nil, err
	}
	records := make([]agent.BatchRecord, len(rows))
	for i, v := range rows {
		r := &records[i]
		if err := json.Unmarshal([]byte(v.Payload), r); err != nil {
			return nil, err
		}
		if r.Batch.Active() {
			r.Batch.Status = "interrupted"
			r.Batch.Running = 0
			if err := s.SaveBatch(ctx, *r); err != nil {
				return nil, err
			}
		}
	}
	return records, nil
}
