// Package taskhistory stores Fleet task metadata in the coordinator database.
package taskhistory

import (
	"context"
	"crypto/rand"
	"fmt"
	"sync"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/fleet/internal/domain/task"
)

// The database is owned by Fleet. Queries share the same schema in PostgreSQL
// and SQLite. The private file mode and singleton coordinator lock are set up
// by the owner before Open.
type Store struct {
	db      *cask.DB
	mu      sync.Mutex
	pending map[string]terminal
}
type terminal struct{ status, finished string }

func Open(ctx context.Context, db *cask.DB) (*Store, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	statements := []string{
		`CREATE TABLE IF NOT EXISTS fleet_task_runs (id text PRIMARY KEY, agent_id text NOT NULL, agent_name text NOT NULL, model text NOT NULL, status text NOT NULL, started_at text NOT NULL, finished_at text NOT NULL DEFAULT '')`,
		`CREATE INDEX IF NOT EXISTS fleet_task_runs_agent ON fleet_task_runs (agent_id, id)`,
		`CREATE INDEX IF NOT EXISTS fleet_task_runs_status ON fleet_task_runs (status, id)`,
		`CREATE INDEX IF NOT EXISTS fleet_task_runs_agent_status ON fleet_task_runs (agent_id, status, id)`,
		`UPDATE fleet_task_runs SET status='interrupted' WHERE status='running'`,
	}
	if err := db.Tx(ctx, func(ctx context.Context) error {
		for _, stmt := range statements {
			if _, err := db.Exec(ctx, stmt); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return &Store{db: db, pending: make(map[string]terminal)}, nil
}

// Start durably reserves the task ID before any prompt can reach the worker.
func (s *Store) Start(ctx context.Context, agent, name, model string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	now := time.Now().UTC()
	var random [12]byte
	rand.Read(random[:])
	id := fmt.Sprintf("%016x-%x", now.UnixNano(), random)
	_, err := s.db.Exec(ctx, `INSERT INTO fleet_task_runs (id,agent_id,agent_name,model,status,started_at) VALUES (@id,@agent,@name,@model,'running',@started)`, cask.Args{"id": id, "agent": agent, "name": name, "model": model, "started": now.Format(time.RFC3339Nano)})
	return id, err
}

// Finish keeps an observed outcome for retry if persistence is temporarily
// unavailable. Queries fail instead of returning a falsely running task.
func (s *Store) Finish(id, status string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending[id] = terminal{status, time.Now().UTC().Format(time.RFC3339Nano)}
	return s.flush(ctx)
}

// Flush retries pending terminal writes before a graceful shutdown or a read.
func (s *Store) Flush(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flush(ctx)
}

func (s *Store) flush(ctx context.Context) error {
	for id, v := range s.pending {
		if _, err := s.db.Exec(ctx, `UPDATE fleet_task_runs SET status=@status, finished_at=@finished WHERE id=@id AND status='running'`, cask.Args{"id": id, "status": v.status, "finished": v.finished}); err != nil {
			return err
		}
		delete(s.pending, id)
	}
	return nil
}

func (s *Store) Page(ctx context.Context, q task.Query) (task.Page, error) {
	if err := q.Validate(); err != nil {
		return task.Page{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := s.Flush(ctx); err != nil {
		return task.Page{}, err
	}
	limit := q.Limit
	if limit == 0 {
		limit = 20
	}
	args := cask.Args{"n": limit + 1}
	stmt := `SELECT id,agent_id,agent_name,model,status,started_at,finished_at FROM fleet_task_runs WHERE 1=1`
	if q.Agent != "" {
		stmt += " AND agent_id=@agent"
		args["agent"] = q.Agent
	}
	if q.Status != "" {
		stmt += " AND status=@status"
		args["status"] = q.Status
	}
	if q.Cursor != "" {
		stmt += " AND id<@cursor"
		args["cursor"] = q.Cursor
	}
	rows, err := s.db.List[task.Task](ctx, stmt+" ORDER BY id DESC LIMIT @n", args)
	if err != nil {
		return task.Page{}, err
	}
	page := task.Page{Items: rows}
	if len(rows) > limit {
		page.Items = rows[:limit]
		page.NextCursor = rows[limit-1].ID
	}
	return page, nil
}
