package persistence

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/wake"
)

func testAuditQuery(t *testing.T, db *cask.DB, mode string) {
	t.Helper()
	ctx := t.Context()
	trail, err := NewAuditTrail(db, mode)
	if err != nil {
		t.Fatal(err)
	}
	if err := trail.CreateTables(ctx); err != nil {
		t.Fatal(err)
	}
	alice := wake.WithOrigin(ctx, wake.Origin{Actor: wake.UserActor("alice")})
	other := wake.WithOrigin(ctx, wake.Origin{Actor: wake.UserActor("other")})
	const secret = "a-sensitive-value"
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	// Represents records from older Fleet writers with fields the list must omit.
	for i, v := range []struct {
		context            context.Context
		stream, id, action string
		out                wake.Outcome
	}{
		{alice, "fleet", "alpha", "agent.start", wake.Success}, {alice, "fleet", "alpha", "agent.start", wake.Failed},
		{other, "fleet", "alpha", "agent.start", wake.Success}, {alice, "fleet", "beta", "agent.start", wake.Success},
		{alice, "other", "alpha", "agent.start", wake.Success}, {alice, "fleet", "alpha", "agent.stop", wake.Success},
	} {
		_, err := trail.recorder.Record(v.context, wake.Event{OccurredAt: base.Add(time.Duration(i) * time.Second), Stream: v.stream, Action: v.action, Outcome: v.out, Resource: wake.Resource{Type: "agent", ID: v.id}, Reason: secret, Attrs: map[string]any{"example": secret}, TraceID: secret})
		if err != nil {
			t.Fatal(err)
		}
	}
	f := agent.AuditQuery{ActorID: "alice", Action: "agent.start", AgentID: "alpha", Limit: 1}
	first, err := trail.Query(ctx, f)
	if err != nil || len(first.Items) != 1 || first.NextCursor == "" || first.Storage != mode || first.Items[0].Outcome != "failed" {
		t.Fatalf("first: %#v, %v", first, err)
	}
	out, _ := json.Marshal(first)
	if strings.Contains(string(out), secret) {
		t.Fatalf("leaked audit details: %s", out)
	}
	f.Cursor = first.NextCursor
	second, err := trail.Query(ctx, f)
	if err != nil || len(second.Items) != 1 || second.NextCursor != "" || second.Items[0].Outcome != "success" || second.Items[0].ID == first.Items[0].ID {
		t.Fatalf("next: %#v, %v", second, err)
	}
	f.Outcome = "success"
	if _, err = trail.Query(ctx, f); !errors.Is(err, agent.ErrInvalidInput) {
		t.Fatalf("cursor accepted with different filters: %v", err)
	}
	f.Cursor = ""
	filtered, err := trail.Query(ctx, f)
	if err != nil || len(filtered.Items) != 1 || filtered.Items[0].ID != second.Items[0].ID {
		t.Fatalf("outcome: %#v, %v", filtered, err)
	}
	f.ActorID = "unknown"
	filtered, err = trail.Query(ctx, f)
	if err != nil || filtered.Items == nil || len(filtered.Items) != 0 {
		t.Fatalf("empty: %#v, %v", filtered, err)
	}
	for _, q := range []agent.AuditQuery{{Action: "read-other"}, {Outcome: "anything"}, {Limit: -1}, {Limit: 101}, {Cursor: "not-a-cursor"}, {ActorID: strings.Repeat("x", 257)}} {
		if _, err := trail.Query(ctx, q); !errors.Is(err, agent.ErrInvalidInput) {
			t.Errorf("bad filter: %#v, %v", q, err)
		}
	}
}

func TestAuditQuerySQLite(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenLocalHistoryDB(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	testAuditQuery(t, db, "file")
	st, err := os.Stat(filepath.Join(dir, "history.sqlite"))
	if err != nil || st.Mode().Perm() != 0600 {
		t.Fatalf("unsafe permissions: %v %v", st, err)
	}
}
