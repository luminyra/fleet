package cluster

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/crew"
	"github.com/luminyra/fleet/internal/core"
)

// An enqueue that hangs holds up its own launch only. Its slot is taken
// meanwhile, so that no other launch exceeds the capacity.
func TestReserveDuringEnqueue(t *testing.T) {
	t.Parallel()
	h, err := New(map[string]string{"east": strings.Repeat("A", 32)})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if _, err := h.crew.Open(t.Context(), "east", crew.Open{Info: []byte(`{"capacity":2,"models":["demo"]}`)}); err != nil {
		t.Fatal(err)
	}
	cfg := core.Config{Node: "auto", Model: "demo"}
	// The commit of an enqueue ends in the observer, which needs this lock.
	h.history.mu.Lock()
	type result struct {
		p   *remote
		err error
	}
	results := make(chan result, 8)
	for range cap(results) {
		go func() { p, err := h.reserve("a", cfg, nil); results <- result{p, err} }()
	}
	refused := 0
	for refused < cap(results)-2 {
		select {
		case r := <-results:
			if !errors.Is(r.err, ErrUnavailable) {
				t.Fatalf("got %v, %v while both slots are taken", r.p, r.err)
			}
			refused++
		case <-time.After(5 * time.Second):
			h.history.mu.Unlock()
			t.Fatal("a hanging enqueue blocks other launches")
		}
	}
	unlocked := make(chan struct{})
	go func() { h.mu.Lock(); defer h.mu.Unlock(); close(unlocked) }()
	select {
	case <-unlocked:
	case <-time.After(5 * time.Second):
		t.Fatal("a hanging enqueue blocks exchanges")
	}
	if n := h.Nodes()[0]; n.Active != 2 || n.Admission.Starting != 2 {
		t.Fatalf("reserved slots are not counted: %+v", n)
	}
	h.history.mu.Unlock()
	for range 2 {
		if r := <-results; r.err != nil || h.lookup(t.Context(), r.p.id, "east") != r.p {
			t.Fatalf("launch: %v", r.err)
		}
	}
}

func TestReserveRollback(t *testing.T) {
	t.Parallel()
	h, err := New(map[string]string{"east": strings.Repeat("A", 32)})
	if err != nil {
		t.Fatal(err)
	}
	db := storeInSQLite(t, h)
	defer db.Close()
	defer h.Close()
	if _, err := h.crew.Open(t.Context(), "east", crew.Open{Info: []byte(`{"capacity":1,"models":["demo"]}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(t.Context(), "ALTER TABLE process RENAME TO away"); err != nil {
		t.Fatal(err)
	}
	cfg := core.Config{Node: "east", Model: "demo"}
	if _, err := h.reserve("a", cfg, nil); err == nil || errors.Is(err, ErrUnavailable) {
		t.Fatal("expected a failed enqueue", err)
	}
	if n := h.Nodes()[0]; n.Active != 0 || n.Admission.Starting != 0 || len(h.launching) != 0 {
		t.Fatalf("slot leaked: %+v", n)
	}
	if _, err := db.Exec(t.Context(), "ALTER TABLE away RENAME TO process"); err != nil {
		t.Fatal(err)
	}
	if _, err := h.reserve("a", cfg, nil); err != nil {
		t.Fatal(err)
	}
}
