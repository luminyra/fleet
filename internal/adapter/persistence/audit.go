package persistence

import (
	"context"
	"errors"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/luminyra/cask"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/wake"
	_ "modernc.org/sqlite"
)

// OpenLocalHistoryDB opens the single-process history store alongside the
// agent catalog. Precreating the database with mode 0600 protects the file
// even if an operator has supplied a less restrictive data directory.
func OpenLocalHistoryDB(dir string) (*cask.DB, error) {
	path, err := filepath.Abs(filepath.Join(dir, "history.sqlite"))
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err == nil {
		if err := f.Close(); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("Fleet history requires a private database file")
	}
	dsn := (&url.URL{Scheme: "file", Path: path}).String()
	return cask.Open("sqlite", cask.PoolConfig{URL: dsn, MaxOpenConns: 1}, cask.Config{Dialect: cask.SQLite})
}

// AuditTrail uses the same Wake table in file mode and in PostgreSQL. The
// latter may already contain events from versions preceding the list API.
type AuditTrail struct {
	recorder *wake.Recorder
	store    *wake.SQL
	mode     string
}

func NewAuditTrail(db *cask.DB, mode string) (*AuditTrail, error) {
	store, err := wake.NewSQL(db, wake.SQLConfig{Table: "fleet_wake_events"})
	if err != nil {
		return nil, err
	}
	recorder, err := wake.New(store, wake.Options{})
	if err != nil {
		return nil, err
	}
	return &AuditTrail{recorder: recorder, store: store, mode: mode}, nil
}

func (s *AuditTrail) CreateTables(ctx context.Context) error { return s.store.CreateTables(ctx) }

// record is used within the PostgreSQL catalog transaction for definition changes.
func (s *AuditTrail) record(ctx context.Context, id, action string, outcome wake.Outcome) error {
	return s.recordResource(ctx, "agent", id, action, outcome)
}

func (s *AuditTrail) recordResource(ctx context.Context, kind, id, action string, outcome wake.Outcome) error {
	actor := wake.OriginFrom(ctx).Actor
	if actor.Kind == "" {
		actor = wake.SystemActor("fleet")
	}
	_, err := s.recorder.Record(ctx, wake.Event{Stream: "fleet", Actor: actor, Action: kind + "." + action, Outcome: outcome, Resource: wake.Resource{Type: kind, ID: id}})
	return err
}

// RecordAction is best effort after process commands and file catalog writes:
// these side effects cannot be rolled back if the audit store is unavailable.
func (s *AuditTrail) RecordAction(ctx context.Context, id, action string, result error) {
	s.RecordOperation(ctx, "agent", id, action, result)
}

func (s *AuditTrail) RecordOperation(ctx context.Context, kind, id, action string, result error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	outcome := wake.Success
	if result != nil {
		outcome = wake.Failed
	}
	if err := s.recordResource(ctx, kind, id, action, outcome); err != nil {
		slog.ErrorContext(ctx, "Fleet action audit failed", kind, id, "action", action)
	}
}

func (s *AuditTrail) Query(ctx context.Context, f agent.AuditQuery) (agent.AuditPage, error) {
	empty := agent.AuditPage{}
	for _, id := range []string{f.ActorID, f.AgentID} {
		if !utf8.ValidString(id) || strings.IndexFunc(id, unicode.IsControl) >= 0 {
			return empty, agent.ValidationError{Msg: "invalid audit identity filter"}
		}
	}
	if f.Limit < 0 || f.Limit > 100 || len(f.Cursor) > 1024 {
		return empty, agent.ValidationError{Msg: "invalid audit pagination"}
	}
	switch f.Action {
	case "batch.start", "batch.stop", "batch.cancel", "batch.retry", "node.pause", "node.resume", "node.limit", "node.reset", "", "agent.create", "agent.update", "agent.delete", "agent.import", "agent.start", "agent.stop", "agent.restart", "agent.prompt", "agent.abort":
	default:
		return empty, agent.ValidationError{Msg: "unknown audit action"}
	}
	switch f.Outcome {
	case "", "success", "failed":
	default:
		return empty, agent.ValidationError{Msg: "unknown audit outcome"}
	}
	if f.Limit == 0 {
		f.Limit = 20
	}
	q := wake.Query{Stream: "fleet", ActorID: f.ActorID, ResourceID: f.AgentID, Action: f.Action, Outcome: wake.Outcome(f.Outcome), Limit: f.Limit, Cursor: f.Cursor}
	if f.AgentID != "" {
		q.ResourceType = "agent"
	}
	if err := q.Validate(); err != nil {
		return empty, agent.ValidationError{Msg: "invalid audit filter or cursor"}
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	p, err := s.recorder.Query(ctx, q)
	if errors.Is(err, wake.ErrBadCursor) {
		return empty, agent.ValidationError{Msg: "invalid audit cursor"}
	}
	if err != nil {
		return empty, err
	}
	out := agent.AuditPage{Storage: s.mode, Items: make([]agent.AuditEntry, 0, len(p.Events)), NextCursor: p.Next}
	for _, r := range p.Events {
		row := agent.AuditEntry{ID: r.ID, At: r.OccurredAt, ActorID: r.Actor.ID, ActorKind: string(r.Actor.Kind), Action: r.Action, Outcome: string(r.Outcome)}
		if r.Resource.Type == "batch" {
			row.BatchID = r.Resource.ID
		} else if r.Resource.Type == "node" {
			row.NodeID = r.Resource.ID
		} else {
			row.AgentID = r.Resource.ID
		}
		out.Items = append(out.Items, row)
	}
	return out, nil
}
