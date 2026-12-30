//go:build integration

package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/cask/casktest"
	"github.com/luminyra/crew"
	"github.com/luminyra/fleet/internal/core"
)

// The dedicated test database must never be shared with a running Fleet.
// Each run gets a private schema and drops only that schema.
func TestPostgresRestart(t *testing.T) {
	dsn := testSchema(t)
	ctx := t.Context()
	tokens := map[string]string{"east": strings.Repeat("e", 32)}
	open := func() *Hub {
		t.Helper()
		h, err := NewPostgres(ctx, tokens, dsn)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	first := open()
	defer first.Close()
	aborted, stop := context.WithCancel(ctx)
	stop()
	if first.Healthy(aborted) || !first.Healthy(ctx) {
		t.Fatal("probe cancellation should leave a usable owner")
	}

	if other, err := NewPostgres(ctx, tokens, dsn); err == nil {
		other.Close()
		t.Fatal("simultaneous owner accepted")
	}
	meta, _ := json.Marshal(core.Node{Capacity: 1, Models: []string{"test"}})
	session, err := first.crew.Open(ctx, "east", crew.Open{Info: meta})
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a crash by driving the persistent Crew layer directly,
	// leaving no in-memory supervisor to cancel these on close.
	var ids []string
	for i := range 4 {
		cmd, err := first.crew.Enqueue(ctx, crew.Enqueue{Kind: kind, Executor: "east", Payload: launch{ID: "demo", Config: core.Config{Model: "test"}}})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, cmd.ID)
		if i == 3 {
			break
		}
		batch, err := first.crew.Poll(ctx, session.Session, 1, 0)
		if err != nil || len(batch.Commands) != 1 {
			t.Fatalf("poll %d: %v", i, err)
		}
		got := batch.Commands[0]
		ref := crew.Ref{Kind: got.Kind, ID: got.ID, Delivery: got.Delivery}
		switch i {
		case 0:
			_, err = first.crew.Finish(ctx, session.Session, ref, crew.Result{ID: "receipt", State: crew.Succeeded, Output: []byte(`{"ok":true}`)})
		case 1:
			_, err = first.crew.Ack(ctx, session.Session, ref)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if first.Healthy(ctx) {
		t.Fatal("closed coordinator reports healthy")
	}
	second := open()
	defer second.Close()
	if nodes := second.Nodes(); len(nodes) != 1 || nodes[0].Online || nodes[0].Capacity != 1 || nodes[0].Active != 0 {
		t.Fatalf("old session was not fenced: %+v", nodes)
	}
	for i, id := range ids {
		c, err := second.crew.Get(ctx, kind, id)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			if c.State != crew.Succeeded || string(c.Output) != `{"ok":true}` {
				t.Fatalf("lost result: %+v", c)
			}
		} else if c.State != crew.Canceled {
			t.Fatalf("state %s survived restart", c.State)
		}
	}
	reopened, err := second.crew.Open(ctx, "east", crew.Open{Info: meta})
	if err != nil || reopened.Session.Generation <= session.Session.Generation {
		t.Fatalf("invalid reconnect generation: %v", err)
	}
	if _, err := second.crew.Heartbeat(ctx, session.Session); !errors.Is(err, crew.ErrStaleSession) {
		t.Fatal("stale session accepted")
	}
	if batch, err := second.crew.Poll(ctx, reopened.Session, 1, 0); err != nil || len(batch.Commands) > 0 {
		t.Fatalf("unexpected replay: %v", err)
	}
	if !second.Healthy(ctx) {
		t.Fatal("live coordinator reports unhealthy")
	}
	var terminated bool
	if err := second.storage.pool.QueryRowContext(ctx, "SELECT pg_terminate_backend($1)", second.storage.ownerPID).Scan(&terminated); err != nil || !terminated {
		t.Fatal("could not terminate this test's lock session")
	}
	until := time.Now().Add(3 * time.Second)
	for second.Healthy(ctx) {
		if time.Now().After(until) {
			t.Fatal("lost lock remained healthy")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := second.reserve("lost", core.Config{Model: "test", Node: "auto"}, func(core.Event) {}); !errors.Is(err, ErrUnavailable) {
		t.Fatal("dispatch after lost ownership")
	}
	for until := time.Now().Add(6 * time.Second); !second.closed.Load(); {
		if time.Now().After(until) {
			t.Fatal("lost connection did not close the scheduler")
		}
		time.Sleep(50 * time.Millisecond)
	}
	select {
	case <-second.Lost():
	case <-time.After(time.Second):
		t.Fatal("the loss was not reported")
	}
	state := second.ControlPlane()
	if state.Ready || state.Mode != "unavailable" || state.Reason != "lost coordinator lock" || second.WriteAvailable() {
		t.Fatalf("unexpected state after losing ownership: %+v", state)
	}
	w := httptest.NewRecorder()
	second.Handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("worker traffic after losing ownership: %d", w.Code)
	}
}

// pausable forwards connections to PostgreSQL until it is told to stall.
type pausable struct {
	gate sync.RWMutex // held for writing while stalled
	mu   sync.Mutex
	all  []net.Conn
}

func (p *pausable) serve(ln net.Listener, target string) {
	for {
		in, err := ln.Accept()
		if err != nil {
			return
		}
		out, err := net.Dial("tcp", target)
		if err != nil {
			in.Close()
			continue
		}
		p.mu.Lock()
		p.all = append(p.all, in, out)
		p.mu.Unlock()
		copy := func(to, from net.Conn) {
			defer to.Close()
			b := make([]byte, 32<<10)
			for {
				n, err := from.Read(b)
				p.gate.RLock()
				p.gate.RUnlock()
				if n > 0 {
					if _, err := to.Write(b[:n]); err != nil {
						return
					}
				}
				if err != nil {
					return
				}
			}
		}
		go copy(in, out)
		go copy(out, in)
	}
}

// A lock session that answers late still holds the lock. One that is gone
// does not, whatever the pool can still reach.
func TestPostgresSlowOwner(t *testing.T) {
	t.Parallel()
	dsn, err := url.Parse(testSchema(t))
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	link := new(pausable)
	go link.serve(ln, dsn.Host)
	dsn.Host = ln.Addr().String()
	h, err := NewPostgres(t.Context(), map[string]string{"east": strings.Repeat("e", 32)}, dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	time.Sleep(sweepInterval)
	link.gate.Lock()
	time.Sleep(4 * time.Second)
	link.gate.Unlock()
	time.Sleep(2 * sweepInterval)
	select {
	case <-h.Lost():
		t.Fatal("gave up a lock that it still held")
	default:
	}
	if !h.WriteAvailable() || !h.Healthy(t.Context()) {
		t.Fatal("did not recover from a pause")
	}
	link.mu.Lock()
	for _, c := range link.all {
		c.Close()
	}
	link.mu.Unlock()
	select {
	case <-h.Lost():
	case <-time.After(sweepInterval + ownerPatience + 5*time.Second):
		t.Fatal("kept a lock whose session is gone")
	}
	if h.WriteAvailable() || h.ControlPlane().Mode != "unavailable" {
		t.Fatal("still accepts writes")
	}
}

func TestPostgresWorkers(t *testing.T) {
	dsn := testSchema(t)
	testTwoWorkers(t, func(tokens map[string]string) (*Hub, error) {
		return NewPostgres(t.Context(), tokens, dsn)
	})
}

func testSchema(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("FLEET_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set FLEET_TEST_DATABASE_URL to a disposable PostgreSQL database")
	}
	return casktest.URL(t, "FLEET_TEST_DATABASE_URL")
}
