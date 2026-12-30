package cluster

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/luminyra/cask"
	caskpg "github.com/luminyra/cask/postgres"
	"github.com/luminyra/crew"
	"github.com/luminyra/tide"
)

// Fleet has one interactive coordinator. Losing the dedicated PostgreSQL
// session releases ownership; never let a pool reconnect it transparently.
type postgres struct {
	ownerPID  uint32
	owner     *sql.Conn
	pool      *sql.DB
	db        *cask.DB
	processes *tide.SQLStore
	executors *crew.SQLStore
}

// NewPostgres opens Fleet's own Crew and Tide tables. The DSN must point at
// a direct or session-pooled PostgreSQL connection. No memory fallback.
func NewPostgres(ctx context.Context, tokens map[string]string, dsn string) (*Hub, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("missing Fleet database URL")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cfg := cask.PoolConfig{URL: dsn, MaxOpenConns: 17, MaxIdleConns: 4}
	db, err := cask.Open(caskpg.Driver, cfg, cask.Config{Dialect: cask.Postgres})
	if err != nil {
		return nil, errors.New("invalid Fleet database URL")
	}
	// Pin one of the 17 slots for the entire leadership session. A sql.Conn
	// never reconnects. Acquiring another session would lose our fence.
	connect, done := context.WithTimeout(ctx, 5*time.Second)
	owner, err := db.Pool().Conn(connect)
	done()
	if err != nil {
		_ = db.Close()
		return nil, errors.New("cannot connect to Fleet PostgreSQL")
	}
	p := &postgres{owner: owner, pool: db.Pool(), db: db}
	ok := false
	defer func() {
		if !ok {
			_ = p.close()
		}
	}()
	var acquired bool
	// A session pooler may report its own PID on the wire.
	const lock = "SELECT pg_backend_pid(), pg_try_advisory_lock(hashtextextended('luminyra.fleet.crew',0))"
	if err = owner.QueryRowContext(ctx, lock).Scan(&p.ownerPID, &acquired); err != nil {
		return nil, errors.New("cannot acquire Fleet PostgreSQL lock")
	}
	if !acquired {
		return nil, errors.New("another Fleet coordinator owns this database")
	}
	// Crew emits no external notices (Topic is empty). Its interrupts share
	// the same cask transaction as the corresponding Tide transition.
	if p.processes, err = tide.NewSQLStore(p.db, tide.SQLConfig{Table: "fleet_tide_process"}); err != nil {
		return nil, err
	}
	if p.executors, err = crew.NewSQLStore(p.db, crew.SQLConfig{Prefix: "fleet_crew_"}); err != nil {
		return nil, err
	}
	h, err := newHub(ctx, tokens, p)
	if err != nil {
		return nil, err
	}
	ok = true
	return h, nil
}

// Catalog returns the shared pool for definitions and audit records.
// A local-only process has no hub; an in-memory hub also uses local files.
func (h *Hub) Catalog() *cask.DB {
	if h == nil || h.storage == nil {
		return nil
	}
	return h.storage.db
}

// Healthy checks the pool and leadership without sending a request on
// the lock session: canceling a caller must never release the lock.
func (h *Hub) Healthy(ctx context.Context) bool {
	if h.closed.Load() {
		return false
	}
	if h.storage == nil {
		return true
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	// PostgreSQL exposes a bigint advisory key in the high and low 32 bits.
	const query = `SELECT EXISTS (
    SELECT FROM pg_locks WHERE locktype='advisory' AND granted AND pid=$1
      AND objsubid=1 AND (classid::bigint << 32 | objid::bigint)
          = hashtextextended('luminyra.fleet.crew',0)
 )`
	var owned bool
	err := h.storage.pool.QueryRowContext(ctx, query, h.storage.ownerPID).Scan(&owned)
	return err == nil && owned && !h.closed.Load()
}

// ownerPatience is how long the lock session may take to answer. A new
// coordinator waits longer than this before it starts agents by itself.
const ownerPatience = 5 * time.Second

// pingOwner reports whether this process still holds the lock. The lock
// belongs to the session, so a slow answer on it proves ownership. After an
// error there is no session: the driver closes a connection whose ping fails.
// A new one could not get the lock back safely, so there is no second try.
//
// Only the background sweep loop uses this connection after initialization.
// Hub.Close waits for that loop to finish before closing the connection.
func (p *postgres) pingOwner(ctx context.Context) bool {
	probe, stop := context.WithTimeout(ctx, ownerPatience)
	defer stop()
	return p.owner.PingContext(probe) == nil
}

func (p *postgres) close() error {
	// Close the pool first so the lock holder is never returned for reuse.
	err := p.db.Close()
	if closeErr := p.owner.Close(); !errors.Is(closeErr, sql.ErrConnDone) {
		err = errors.Join(err, closeErr)
	}
	return err
}

// Reconcile before accepting any worker requests. An interactive launch
// cannot survive loss of its RPC channels. Never replay it; completed and
// unknown outcomes remain available for inspection.
func (p *postgres) recover(ctx context.Context, hub *crew.Hub) error {
	return p.db.Tx(ctx, func(ctx context.Context) error {
		if err := p.processes.CreateTables(ctx); err != nil {
			return err
		}
		if err := p.executors.CreateTables(ctx); err != nil {
			return err
		}
		q := crew.Query{States: []crew.State{crew.Queued, crew.Delivered, crew.Running}, Limit: 256}
		for {
			page, err := hub.List(ctx, kind, q)
			if err != nil {
				return err
			}
			for _, cmd := range page.Items {
				if _, err := hub.Cancel(ctx, kind, cmd.ID, "Fleet coordinator restarted"); err != nil {
					return err
				}
			}
			if page.Next == "" {
				break
			}
			q.After = page.Next
		}
		after := ""
		for {
			list, err := hub.Executors(ctx, after, 256)
			if err != nil {
				return err
			}
			for _, e := range list {
				if e.Open {
					if err := hub.Close(ctx, crew.Session{Executor: e.ID, Generation: e.Generation}, "Fleet coordinator restarted"); err != nil {
						return err
					}
				}
				after = e.ID
			}
			if len(list) < 256 {
				return nil
			}
		}
	})
}
