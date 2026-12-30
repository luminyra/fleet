package persistence

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/codec/json"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/wake"
)

// Controls shares the history database. A new coordinator fences stale
// writers before it reads policies or recovers interrupted commands.
type Controls struct {
	db      *cask.DB
	owner   string
	epoch   int64
	settled bool
	pg      *PostgresCatalog
}

// OpenControls takes ownership and starts a new epoch.
func OpenControls(ctx context.Context, db *cask.DB, pg *PostgresCatalog) (*Controls, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	s := &Controls{db: db, owner: rand.Text(), pg: pg}
	err := db.Tx(ctx, func(ctx context.Context) error {
		type ownership struct {
			Owner, Latest string
			Released      bool
		}
		args := cask.Args{"owner": s.owner}
		// Writers hold a share lock on this row, so wait for them first.
		if _, err := db.Exec(ctx, `UPDATE fleet_control_owner SET owner=owner WHERE singleton=1`); err != nil {
			return err
		}
		last, err := db.Get[ownership](ctx, `SELECT o.owner AS latest, e.owner AS owner, e.released AS released
			FROM fleet_control_owner o JOIN fleet_control_epoch e ON e.singleton=o.singleton WHERE o.singleton=1`)
		switch {
		case errors.Is(err, cask.ErrNotFound):
			s.settled = true
		case err != nil:
			return err
		default:
			s.settled = last.Released && last.Owner == last.Latest
			if last.Owner != last.Latest {
				// An earlier version of Fleet has run since, without
				// recording whom operators stopped. Start none by surprise.
				if _, err := db.Exec(ctx, `UPDATE fleet_agent_desired SET desired='stopped'`); err != nil {
					return err
				}
			}
		}
		if _, err := db.Exec(ctx, `INSERT INTO fleet_control_owner VALUES (1,@owner) ON CONFLICT(singleton) DO UPDATE SET owner=excluded.owner`, args); err != nil {
			return err
		}
		s.epoch, err = db.Get[int64](ctx, `INSERT INTO fleet_control_epoch (singleton,epoch,owner,released) VALUES (1,1,@owner,false)
			ON CONFLICT(singleton) DO UPDATE SET epoch=fleet_control_epoch.epoch+1, owner=excluded.owner, released=false RETURNING epoch`, args)
		if err == nil && pg != nil && !pg.Healthy(ctx) {
			return agent.ErrCatalogUnavailable
		}
		return err
	})
	return s, err
}

// Epoch numbers this ownership. It is higher than that of any earlier owner.
func (s *Controls) Epoch() uint64 { return uint64(s.epoch) }

// Settled reports whether the previous owner is known to have stopped its
// agents. After a crash or a lost lock it may still be doing so.
func (s *Controls) Settled() bool { return s.settled }

// Release records that this owner has stopped its agents.
func (s *Controls) Release(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.Fence(ctx, func(ctx context.Context) error {
		_, err := s.db.Exec(ctx, `UPDATE fleet_control_epoch SET released=true WHERE singleton=1`)
		return err
	})
}

// Fence runs fn in a transaction that fails if another coordinator has taken
// over, and that the next one waits for.
func (s *Controls) Fence(ctx context.Context, fn func(context.Context) error) error {
	stmt := `SELECT e.epoch FROM fleet_control_owner o JOIN fleet_control_epoch e ON e.singleton=o.singleton
		WHERE o.singleton=1 AND o.owner=@owner AND e.owner=@owner AND e.epoch=@epoch`
	if s.db.Dialect().Is(cask.Postgres) {
		stmt += " FOR SHARE OF o" // SQLite has a single writer
	}
	return s.db.Tx(ctx, func(ctx context.Context) error {
		_, err := s.db.Get[int64](ctx, stmt, cask.Args{"owner": s.owner, "epoch": s.epoch})
		if errors.Is(err, cask.ErrNotFound) {
			return agent.ErrCatalogUnavailable
		}
		if err != nil {
			return err
		}
		return fn(ctx)
	})
}

func (s *Controls) write(ctx context.Context, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if s.pg != nil && !s.pg.Healthy(ctx) {
		return agent.ErrCatalogUnavailable
	}
	return s.Fence(ctx, fn)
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

// LoadDesired returns what operators last asked for, by agent ID.
func (s *Controls) LoadDesired(ctx context.Context) (map[string]string, error) {
	type row struct{ AgentID, Desired string }
	rows, err := s.db.List[row](ctx, `SELECT agent_id,desired FROM fleet_agent_desired`)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(rows))
	for _, r := range rows {
		out[r.AgentID] = r.Desired
	}
	return out, nil
}

// SaveDesired records what an operator asked for. An empty state forgets the
// agent.
func (s *Controls) SaveDesired(ctx context.Context, id, desired string) error {
	return s.write(ctx, func(ctx context.Context) error {
		if desired == "" {
			_, err := s.db.Exec(ctx, `DELETE FROM fleet_agent_desired WHERE agent_id=@id`, cask.Args{"id": id})
			return err
		}
		_, err := s.db.Exec(ctx, `INSERT INTO fleet_agent_desired (agent_id,desired) VALUES (@id,@desired) ON CONFLICT(agent_id) DO UPDATE SET desired=excluded.desired`, cask.Args{"id": id, "desired": desired})
		return err
	})
}

// storedBatch is the payload that every version reads. Earlier ones refuse
// unknown fields, so what is new belongs in fleet_batch_targets.
type storedBatch struct {
	Batch    agent.Batch          `json:"batch"`
	Failures []agent.BatchFailure `json:"failures"`
}

// SaveBatch writes the summary of a batch.
func (s *Controls) SaveBatch(ctx context.Context, r agent.BatchRecord) error {
	return s.write(ctx, func(ctx context.Context) error { return s.saveBatch(ctx, r) })
}

func (s *Controls) saveBatch(ctx context.Context, r agent.BatchRecord) error {
	data, err := json.Marshal(storedBatch{r.Batch, r.Failures})
	if err != nil {
		return err
	}
	_, err = s.db.Exec(ctx, `INSERT INTO fleet_batches(id,payload) VALUES (@id,@payload) ON CONFLICT(id) DO UPDATE SET payload=excluded.payload`, cask.Args{"id": r.Batch.ID, "payload": string(data)})
	if err != nil || r.Batch.Status != "queued" {
		return err
	}
	if _, err = s.db.Exec(ctx, `DELETE FROM fleet_batches WHERE id NOT IN (SELECT id FROM fleet_batches ORDER BY id DESC LIMIT @n)`, cask.Args{"n": agent.BatchHistory}); err != nil {
		return err
	}
	for _, table := range []string{"fleet_batch_targets", "fleet_batch_queue"} {
		if _, err = s.db.Exec(ctx, "DELETE FROM "+table+" WHERE batch_id NOT IN (SELECT id FROM fleet_batches)"); err != nil {
			return err
		}
	}
	return nil
}

type targetRow struct {
	BatchID string `db:"batch_id,pk"`
	AgentID string `db:"agent_id,pk"`
	Config  string `db:"config"`
	State   string `db:"state"`
	Code    string `db:"code"`
}

const (
	targetPending = "pending"
	targetDone    = "done"
	targetFailed  = "failed"
)

// QueueBatch records a confirmed batch and each of its targets, so that the
// next coordinator can continue it for the same operator.
func (s *Controls) QueueBatch(ctx context.Context, r agent.BatchRecord, targets []agent.BatchTarget) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if s.pg != nil && !s.pg.Healthy(ctx) {
		return agent.ErrCatalogUnavailable
	}
	rows := make([]targetRow, len(targets))
	for i, t := range targets {
		rows[i] = targetRow{BatchID: r.Batch.ID, AgentID: t.AgentID, Config: t.Config, State: targetPending}
	}
	actor := wake.OriginFrom(ctx).Actor
	return s.Fence(ctx, func(ctx context.Context) error {
		if err := s.saveBatch(ctx, r); err != nil {
			return err
		}
		if _, err := s.db.Exec(ctx, `INSERT INTO fleet_batch_queue (batch_id,actor_kind,actor_id) VALUES (@id,@kind,@actor)`,
			cask.Args{"id": r.Batch.ID, "kind": string(actor.Kind), "actor": actor.ID}); err != nil {
			return err
		}
		return s.db.Table[targetRow]("fleet_batch_targets").InsertAll(ctx, rows)
	})
}

// SaveResults records the outcomes of some targets.
func (s *Controls) SaveResults(ctx context.Context, id string, results []agent.BatchResult) error {
	return s.write(ctx, func(ctx context.Context) error { return s.saveResults(ctx, id, results) })
}

func (s *Controls) saveResults(ctx context.Context, id string, results []agent.BatchResult) error {
	for _, r := range results {
		state := targetDone
		if r.Code != "" {
			state = targetFailed
		}
		if _, err := s.db.Exec(ctx, `UPDATE fleet_batch_targets SET state=@state, code=@code WHERE batch_id=@id AND agent_id=@agent`,
			cask.Args{"state": state, "code": r.Code, "id": id, "agent": r.AgentID}); err != nil {
			return err
		}
	}
	return nil
}

// FinishBatch records the end of a batch with its last outcomes. It will not
// be continued.
func (s *Controls) FinishBatch(ctx context.Context, r agent.BatchRecord, results []agent.BatchResult) error {
	return s.write(ctx, func(ctx context.Context) error {
		if err := s.saveResults(ctx, r.Batch.ID, results); err != nil {
			return err
		}
		if err := s.dequeue(ctx, r.Batch.ID); err != nil {
			return err
		}
		return s.saveBatch(ctx, r)
	})
}

// StopBatch keeps the next coordinator from continuing a canceled batch.
func (s *Controls) StopBatch(ctx context.Context, id string) error {
	return s.write(ctx, func(ctx context.Context) error { return s.dequeue(ctx, id) })
}

func (s *Controls) dequeue(ctx context.Context, id string) error {
	_, err := s.db.Exec(ctx, `DELETE FROM fleet_batch_queue WHERE batch_id=@id`, cask.Args{"id": id})
	return err
}

// ResumableBatch is a batch that an earlier coordinator did not finish.
type ResumableBatch struct {
	ID      string
	Actor   wake.Actor
	Targets []agent.BatchTarget
}

// Recover returns the recent batches, newest first, and those to continue,
// oldest first. Unfinished ones that cannot be continued are interrupted.
func (s *Controls) Recover(ctx context.Context) ([]agent.BatchRecord, []ResumableBatch, error) {
	type row struct{ Payload string }
	rows, err := s.db.List[row](ctx, `SELECT payload FROM fleet_batches ORDER BY id DESC LIMIT @n`, cask.Args{"n": agent.BatchHistory})
	if err != nil {
		return nil, nil, err
	}
	type queued struct{ BatchID, ActorKind, ActorID string }
	queue, err := s.db.List[queued](ctx, `SELECT batch_id,actor_kind,actor_id FROM fleet_batch_queue`)
	if err != nil {
		return nil, nil, err
	}
	actors := make(map[string]wake.Actor, len(queue))
	for _, q := range queue {
		actors[q.BatchID] = wake.Actor{Kind: wake.Kind(q.ActorKind), ID: q.ActorID}
	}
	records := make([]agent.BatchRecord, len(rows))
	var resume []ResumableBatch
	for i, v := range rows {
		var stored storedBatch
		if err := json.Unmarshal([]byte(v.Payload), &stored); err != nil {
			return nil, nil, err
		}
		r := &records[i]
		r.Batch, r.Failures = stored.Batch, stored.Failures
		active := r.Batch.Active()
		if !active && r.Batch.Succeeded+r.Batch.Failed >= r.Batch.Total {
			continue
		}
		targets, err := s.db.List[targetRow](ctx, `SELECT batch_id,agent_id,config,state,code FROM fleet_batch_targets WHERE batch_id=@id ORDER BY agent_id`, cask.Args{"id": r.Batch.ID})
		if err != nil {
			return nil, nil, err
		}
		var pending []agent.BatchTarget
		if len(targets) > 0 { // written together with the outcomes, unlike the summary
			r.Batch.Succeeded, r.Batch.Failed, r.Failures = 0, 0, []agent.BatchFailure{}
		}
		for _, t := range targets {
			switch t.State {
			case targetDone:
				r.Batch.Succeeded++
			case targetFailed:
				r.Batch.Failed++
				r.Failures = append(r.Failures, agent.BatchFailure{AgentID: t.AgentID, Code: t.Code})
			default:
				pending = append(pending, agent.BatchTarget{AgentID: t.AgentID, Config: t.Config})
			}
		}
		r.Batch.Running = 0
		if actor, ok := actors[r.Batch.ID]; ok && active {
			resume = append([]ResumableBatch{{r.Batch.ID, actor, pending}}, resume...)
			continue
		}
		for _, t := range pending {
			r.Skipped = append(r.Skipped, t.AgentID)
		}
		if active {
			r.Batch.Status = "interrupted"
			if err := s.SaveBatch(ctx, *r); err != nil {
				return nil, nil, err
			}
		}
	}
	return records, resume, nil
}
