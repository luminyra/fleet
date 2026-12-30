package taskhistory_test

import (
	"database/sql"
	"errors"
	"os"
	"testing"

	"github.com/luminyra/cask"
	"github.com/luminyra/cask/casktest"
	"github.com/luminyra/fleet/internal/adapter/persistence"
	"github.com/luminyra/fleet/internal/adapter/persistence/migrations"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/fleet/internal/domain/task"
	"github.com/luminyra/fleet/internal/taskhistory"
	_ "modernc.org/sqlite"
)

func TestSQLite(t *testing.T) {
	pool, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	pool.SetMaxOpenConns(1)
	db, err := cask.New(pool, cask.Config{Dialect: cask.SQLite})
	if err != nil {
		t.Fatal(err)
	}
	checkStore(t, db)
}

func TestPostgres(t *testing.T) {
	if os.Getenv("FLEET_TEST_DATABASE_URL") == "" {
		t.Skip("set FLEET_TEST_DATABASE_URL for isolated PostgreSQL test schema")
	}
	checkStore(t, casktest.Open(t, "FLEET_TEST_DATABASE_URL", nil))
}

func checkStore(t *testing.T, db *cask.DB) {
	t.Helper()
	ctx := t.Context()
	if err := migrations.Apply(ctx, db); err != nil {
		t.Fatal(err)
	}
	owner, err := persistence.OpenControls(ctx, db, nil)
	if err != nil {
		t.Fatal(err)
	}
	store, err := taskhistory.Open(ctx, db, owner.Fence)
	if err != nil {
		t.Fatal(err)
	}
	start := func(agent string) string {
		t.Helper()
		id, err := store.Start(ctx, agent, "example", "model")
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	page := func(q task.Query) task.Page {
		t.Helper()
		p, err := store.Page(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	if p := page(task.Query{}); p.Items == nil || len(p.Items) != 0 {
		t.Fatalf("empty page: %+v", p)
	}
	a := start("one")
	b := start("other")
	c := start("one")
	if err := store.Finish(a, task.Completed); err != nil {
		t.Fatal(err)
	}
	if err := store.Finish(b, task.Failed); err != nil {
		t.Fatal(err)
	}
	first := page(task.Query{Agent: "one", Limit: 1})
	if len(first.Items) != 1 || first.Items[0].ID != c || first.NextCursor == "" {
		t.Fatal(first)
	}
	start("one")
	second := page(task.Query{Agent: "one", Limit: 1, Cursor: first.NextCursor})
	if len(second.Items) != 1 || second.Items[0].ID != a || second.NextCursor != "" {
		t.Fatal(second)
	}
	store, err = taskhistory.Open(ctx, db, owner.Fence)
	if err != nil {
		t.Fatal(err)
	}
	p := page(task.Query{Agent: "one", Status: task.Interrupted})
	if len(p.Items) != 2 || p.Items[0].FinishedAt != "" || p.Items[1].FinishedAt != "" {
		t.Fatal(p)
	}
	p = page(task.Query{Status: task.Completed})
	if len(p.Items) != 1 || p.Items[0].ID != a || p.Items[0].FinishedAt == "" || p.Items[0].StartedAt == "" {
		t.Fatal(p)
	}
	for _, q := range []task.Query{{Limit: 101}, {Cursor: "bogus"}, {Status: "ok"}} {
		if _, err := store.Page(ctx, q); !errors.Is(err, task.ErrInvalidQuery) {
			t.Fatalf("%+v %v", q, err)
		}
	}
	// A temporary outage while finishing a task must not leave it looking
	// active to readers once storage recovers.
	lost := start("recovery")
	exec := func(statement string) {
		t.Helper()
		if _, err := db.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	exec("ALTER TABLE fleet_task_runs RENAME TO fleet_task_runs_offline")
	if err := store.Finish(lost, task.Aborted); err == nil {
		t.Fatal("expected final write to fail")
	}
	if _, err := store.Page(ctx, task.Query{}); err == nil {
		t.Fatal("unavailable store reported as empty")
	}
	exec("ALTER TABLE fleet_task_runs_offline RENAME TO fleet_task_runs")
	recovered := page(task.Query{Agent: "recovery"})
	if len(recovered.Items) != 1 || recovered.Items[0].Status != task.Aborted {
		t.Fatal(recovered)
	}

	// Ownership moves on. The epoch grows, and the earlier owner can neither
	// add a task nor touch one of its successor.
	next, err := persistence.OpenControls(ctx, db, nil)
	if err != nil {
		t.Fatal(err)
	}
	if next.Epoch() != owner.Epoch()+1 || next.Settled() {
		t.Fatalf("epoch %d after %d, settled %v", next.Epoch(), owner.Epoch(), next.Settled())
	}
	successor, err := taskhistory.Open(ctx, db, next.Fence)
	if err != nil {
		t.Fatal(err)
	}
	theirs, err := successor.Start(ctx, "fenced", "example", "model")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Start(ctx, "fenced", "example", "model"); !errors.Is(err, agent.ErrCatalogUnavailable) {
		t.Fatalf("stale coordinator started a task: %v", err)
	}
	if err := store.Finish(theirs, task.Failed); !errors.Is(err, agent.ErrCatalogUnavailable) {
		t.Fatalf("stale coordinator finished a task: %v", err)
	}
	if _, err := taskhistory.Open(ctx, db, owner.Fence); !errors.Is(err, agent.ErrCatalogUnavailable) {
		t.Fatalf("stale coordinator interrupted its successor's tasks: %v", err)
	}
	got, err := successor.Page(ctx, task.Query{Agent: "fenced"})
	if err != nil || len(got.Items) != 1 || got.Items[0].Status != task.Running {
		t.Fatal(got, err)
	}
	if err := errors.Join(owner.Release(ctx), next.Release(ctx)); !errors.Is(err, agent.ErrCatalogUnavailable) {
		t.Fatalf("stale release: %v", err)
	}
	if last, err := persistence.OpenControls(ctx, db, nil); err != nil || !last.Settled() || last.Epoch() != next.Epoch()+1 {
		t.Fatal("clean release was not recorded", err)
	}
}
