//go:build integration

package cluster

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/fleet/internal/manager"
	"github.com/luminyra/wake"
)

func TestPostgresControlRecovery(t *testing.T) {
	dsn, ctx, dir := testSchema(t), t.Context(), t.TempDir()
	open := func() (*Hub, *manager.Manager) {
		t.Helper()
		h, err := NewPostgres(ctx, map[string]string{"east": strings.Repeat("e", 32)}, dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { h.Close() })
		m, err := manager.Open(ctx, dir, nil, h)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { m.Close() })
		if err := h.BindPolicies(ctx, m.Controls()); err != nil {
			t.Fatal(err)
		}
		return h, m
	}
	h, m := open()
	if err := m.Controls().SavePolicy(ctx, "east", agent.Admission{Limit: 7}); err != nil {
		t.Fatal(err)
	}
	if err := h.BindPolicies(ctx, m.Controls()); err != nil {
		t.Fatal(err)
	}
	if err := h.SetAdmission("east", "pause", 0); err != nil {
		t.Fatal(err)
	}
	if err := m.Controls().SaveBatch(ctx, agent.BatchRecord{Batch: agent.Batch{ID: "pg", Action: "start", Status: "running", Total: 3}}); err != nil {
		t.Fatal(err)
	}
	m.Close()
	h.Close()
	h2, m2 := open()
	if a := h2.Nodes()[0].Admission; !a.Persistent || !a.Paused || a.Limit != 7 {
		t.Fatalf("policy: %+v", a)
	}
	if records := m2.Batches(); len(records) != 1 || records[0].Status != "interrupted" {
		t.Fatalf("batches: %+v", records)
	}
}

func TestPostgresCatalog(t *testing.T) {
	dsn := testSchema(t)
	dir := t.TempDir()
	ctx := wake.WithOrigin(t.Context(), wake.Origin{Actor: wake.UserActor("operator")})
	local, err := manager.New(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	config := core.Config{Name: "private-name", Model: "local", Workspace: "/project"}
	old, err := local.Create(config)
	if err != nil {
		t.Fatal(err)
	}
	local.Close()
	open := func() *Hub {
		t.Helper()
		h, err := NewPostgres(ctx, map[string]string{"east": strings.Repeat("e", 32)}, dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { h.Close() })
		return h
	}
	restore := func(h *Hub) *manager.Manager {
		t.Helper()
		m, err := manager.Open(t.Context(), dir, nil, h)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { m.Close() })
		return m
	}
	first := open()
	m := restore(first)
	if got, err := m.Get(old.ID); err != nil || got.Config != config || got.Status != "stopped" {
		t.Fatalf("import: %+v, %v", got, err)
	}
	if err := m.DeleteContext(ctx, old.ID); err != nil {
		t.Fatal(err)
	}
	a, err := m.CreateContext(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	config.Node = "east"
	if _, err := m.UpdateContext(ctx, a.ID, config); err != nil {
		t.Fatal(err)
	}
	if err := m.ActionContext(ctx, a.ID, "prompt", "private-prompt"); !errors.Is(err, manager.ErrConflict) {
		t.Fatal(err)
	}
	var count, leaked int
	if err := first.storage.pool.QueryRowContext(ctx, `SELECT count(*) FILTER (WHERE actor_id='operator'),
		count(*) FILTER (WHERE e::text LIKE '%private-%') FROM fleet_wake_events e`).Scan(&count, &leaked); err != nil || count != 4 || leaked != 0 {
		t.Fatalf("audit: %d attributed, %d leaks, %v", count, leaked, err)
	}
	m.Close()
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second := open()
	m = restore(second)
	got := m.List()
	if len(got) != 1 || got[0].ID != a.ID || got[0].Config != config {
		t.Fatal("database did not take precedence over old file")
	}
	stale := m
	m = restore(second)
	if err := stale.Delete(a.ID); err == nil {
		t.Fatal("stale revision accepted")
	}
	if err := m.Delete(a.ID); err != nil {
		t.Fatal(err)
	}
	m = restore(second)
	if len(m.List()) != 0 {
		t.Fatal("deleted definitions came back after restart")
	}
	if data, err := os.ReadFile(filepath.Join(dir, "agents.json")); err != nil || !strings.Contains(string(data), old.ID) {
		t.Fatal("migration must preserve the source file")
	}
	if _, err := second.storage.pool.ExecContext(ctx, "DROP TABLE fleet_wake_events"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Create(config); err == nil || len(m.List()) != 0 {
		t.Fatal("live state changed after audit failure")
	}
	if len(restore(second).List()) != 0 {
		t.Fatal("database edit was not rolled back after audit failure")
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Create(config); err == nil {
		t.Fatal("closed hub accepted edits")
	}
}
