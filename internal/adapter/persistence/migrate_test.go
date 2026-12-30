package persistence

import (
	"errors"
	"testing"

	"github.com/luminyra/cask"
	"github.com/luminyra/fleet/internal/adapter/persistence/migrations"
)

func TestUpgradeLocalSchema(t *testing.T) {
	db, err := OpenLocalHistoryDB(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	testUpgradeSchema(t, db)
}

func testUpgradeSchema(t *testing.T, db *cask.DB) {
	t.Helper()
	ctx := t.Context()
	exec := func(stmt string) {
		t.Helper()
		if _, err := db.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(stmt string, want int) {
		t.Helper()
		got, err := db.Get[int](ctx, stmt)
		if err != nil || got != want {
			t.Fatalf("%s = %d, want %d, err = %v", stmt, got, want, err)
		}
	}

	// Seed the pre-Cask policy table and, on PostgreSQL, the catalog revision.
	exec("CREATE TABLE fleet_worker_policy (node text PRIMARY KEY, paused boolean NOT NULL, cap integer NOT NULL CHECK (cap BETWEEN 0 AND 1024))")
	exec("INSERT INTO fleet_worker_policy VALUES ('worker',true,7)")
	postgres := db.Dialect().Is(cask.Postgres)
	versions := 2
	if postgres {
		versions++
		exec("CREATE TABLE fleet_agent_catalog (singleton boolean PRIMARY KEY CHECK(singleton), revision bigint NOT NULL, configs jsonb NOT NULL CHECK(jsonb_typeof(configs) = 'object'))")
		exec("INSERT INTO fleet_agent_catalog VALUES (true,11,'{}')")
	}
	for range 2 {
		if err := migrations.Apply(ctx, db); err != nil {
			t.Fatal(err)
		}
		expect("SELECT count(*) FROM cask_migrations WHERE finished_at IS NOT NULL", versions)
		expect("SELECT cap FROM fleet_worker_policy WHERE node='worker' AND paused", 7)
		if postgres {
			expect("SELECT revision FROM fleet_agent_catalog WHERE singleton", 11)
		}
	}
	exec("UPDATE cask_migrations SET name='001_foreign.sql' WHERE version=1")
	if err := migrations.Apply(ctx, db); !errors.Is(err, cask.ErrChecksum) {
		t.Fatalf("foreign migration history: %v", err)
	}
	expect("SELECT count(*) FROM cask_migrations WHERE name='001_foreign.sql'", 1)
}
