package manager

import (
	"errors"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/wake"
	"testing"
)

func TestFileAuditFollowsOperatorAndPersistsAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	m, err := New(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := wake.WithOrigin(t.Context(), wake.Origin{Actor: wake.UserActor("operator")})
	a, err := m.CreateContext(ctx, core.Config{Name: "test", Model: "model", Workspace: "/work"})
	if err != nil {
		t.Fatal(err)
	}
	if err = m.ActionContext(ctx, a.ID, "prompt", "never record my prompt"); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if err = m.DeleteContext(ctx, a.ID); err != nil {
		t.Fatal(err)
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	m, err = New(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	page, err := m.QueryAudit(ctx, agent.AuditQuery{ActorID: "operator", AgentID: a.ID})
	if err != nil || len(page.Items) != 3 {
		t.Fatalf("%#v, %v", page, err)
	}
	for i, want := range []string{"agent.delete", "agent.prompt", "agent.create"} {
		if page.Items[i].Action != want {
			t.Errorf("got %s; want %s", page.Items[i].Action, want)
		}
	}
	if page.Items[1].Outcome != "failed" || page.Items[0].Outcome != "success" || page.Items[2].Outcome != "success" {
		t.Fatalf("unexpected outcomes %#v", page)
	}
}
