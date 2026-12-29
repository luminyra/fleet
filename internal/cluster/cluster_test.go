package cluster

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/fleet/internal/core"
)

type fake struct {
	pid     int
	emit    func(core.Event)
	stopped chan struct{}
	once    sync.Once
}

func (f *fake) PID() int { return f.pid }
func (f *fake) Stop() error {
	f.once.Do(func() { f.emit(core.Event{Type: "sandbox.released"}); close(f.stopped) })
	return nil
}
func (f *fake) Wait() error { <-f.stopped; return nil }
func (f *fake) Sample() (core.Sample, error) {
	return core.Sample{At: time.Now(), RSS: 123456, Processes: 1}, nil
}
func (f *fake) Prompt(text string) error {
	if text != "queued" {
		f.emit(core.Event{Type: "user.message", Text: text})
	}
	return nil
}
func (f *fake) Abort() error { f.emit(core.Event{Type: "run.aborted"}); return nil }

func TestTwoWorkers(t *testing.T) {
	t.Parallel()
	testTwoWorkers(t, New)
}

func testTwoWorkers(t *testing.T, open func(map[string]string) (*Hub, error)) {
	t.Helper()
	a, b := strings.Repeat("A", 32), strings.Repeat("B", 32)
	h, err := open(map[string]string{"a": a, "b": b})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	srv := httptest.NewServer(http.StripPrefix("/crew", h))
	defer srv.Close()
	endpoint := srv.URL + "/crew"
	workers := map[string]context.CancelFunc{}
	var wg sync.WaitGroup
	defer func() {
		for _, stop := range workers {
			stop()
		}
		wg.Wait()
	}()
	for i, key := range []string{a, b} {
		id := []string{"a", "b"}[i]
		node := core.Node{Capacity: 1, Models: []string{"demo"}, Shared: i == 0}
		if i == 0 {
			node.Capacity = 2
			node.MaxRuns = 2
		}
		if i == 1 {
			node.Templates = []string{"py"}
			node.BerthBindings = map[string]string{"sandbox": "machine_demo"}
		}
		ctx, cancel := context.WithCancel(t.Context())
		workers[id] = cancel
		wg.Go(func() {
			err := Run(ctx, endpoint, key, node, func(agent string, c core.Config, emit func(core.Event)) (core.Process, error) {
				if c.Node != id {
					t.Errorf("wrong worker %s for %s", id, c.Node)
				}
				emit(core.Event{Type: "ready", Session: agent})
				return &fake{pid: 100 + i, emit: emit, stopped: make(chan struct{})}, nil
			})
			if err != nil {
				t.Errorf("worker: %v", err)
			}
		})
	}
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		n := h.Nodes()
		if n[0].Online && n[1].Online {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("workers offline: %+v", n)
		}
	}
	events := make(chan core.Event, 20)
	emit := func(e core.Event) { events <- e }
	want := func(typ string) core.Event {
		t.Helper()
		select {
		case e := <-events:
			if e.Type != typ {
				t.Fatalf("unexpected event %+v, want %s", e, typ)
			}
			return e
		case <-time.After(3 * time.Second):
			t.Fatal("missing " + typ)
		}
		return core.Event{}
	}
	cfg := core.Config{Model: "demo", Node: "auto", Template: "py"}
	if err := h.SetAdmission("b", "pause", 0); err != nil {
		t.Fatal(err)
	}
	for _, node := range []string{"b", "auto"} {
		cfg.Node = node
		if _, err := h.Start("paused", cfg, emit); !errors.Is(err, ErrUnavailable) {
			t.Fatal(node, err)
		}
	}
	if err := h.SetAdmission("b", "resume", 0); err != nil {
		t.Fatal(err)
	}
	if err := h.SetAdmission("a", "limit", 3); err == nil {
		t.Fatal("accepted limit above capacity")
	}
	if err := h.SetAdmission("a", "limit", 1); err != nil {
		t.Fatal(err)
	}
	cfg.BerthMachineID = "machine_demo"
	if _, err := h.Start("wrong-agent", cfg, emit); !errors.Is(err, ErrUnavailable) {
		t.Fatal("mismatched enrollment", err)
	}
	sandbox, err := h.Start("sandbox", cfg, emit)
	cfg.BerthMachineID = ""
	if err != nil {
		t.Fatal(err)
	}
	if want("node.assigned").AssignedNode != "b" || want("ready").Session != "sandbox" || sandbox.PID() != 101 {
		t.Fatal("bad sandbox placement")
	}
	if _, err := h.Start("overflow", cfg, emit); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	cfg.Template = ""
	p, err := h.Start("ordinary", cfg, emit)
	if err != nil {
		t.Fatal(err)
	}
	if want("node.assigned").AssignedNode != "a" || want("ready").Session != "ordinary" || p.PID() != 100 {
		t.Fatal("bad ordinary placement")
	}
	if nodes := h.Nodes(); nodes[0].Active != 1 || nodes[1].Active != 1 {
		t.Fatalf("active counts: %+v", nodes)
	}
	if _, err := h.Start("limited", cfg, emit); !errors.Is(err, ErrUnavailable) {
		t.Fatal("limit ignored", err)
	}
	if err := h.SetAdmission("a", "pause", 0); err != nil {
		t.Fatal(err)
	}
	if err := h.SetAdmission("a", "reset", 0); err != nil {
		t.Fatal(err)
	}
	if n := h.Nodes()[0]; !n.Admission.Paused || n.Admission.Limit != 0 || n.MaxRuns != 2 || n.Admission.Starting != 0 {
		t.Fatalf("unexpected state %+v", n)
	}
	if s, e := p.Sample(); e != nil || s.RSS != 123456 {
		t.Fatal(s, e)
	}
	if err := p.Prompt("hello"); err != nil {
		t.Fatal(err)
	}
	if want("user.message").Text != "hello" {
		t.Fatal("bad text")
	}
	if err := p.Abort(); err != nil {
		t.Fatal(err)
	}
	want("run.aborted")
	// A shared agent waiting for a slot produces no events until aborted.
	if err := p.Prompt("queued"); err != nil {
		t.Fatal(err)
	}
	begin := time.Now()
	if err := p.Abort(); err != nil {
		t.Fatal(err)
	}
	want("run.aborted")
	t.Logf("queued abort took %s", time.Since(begin))
	if err := p.Stop(); err != nil {
		t.Fatal(err)
	}
	if err := p.Wait(); err != nil {
		t.Fatal(err)
	}
	want("sandbox.released")
	cfg.Node = "a"
	if err := h.SetAdmission("a", "resume", 0); err != nil {
		t.Fatal(err)
	}
	p, err = h.Start("pinned", cfg, emit)
	if err != nil {
		t.Fatal(err)
	}
	if p.PID() != 100 {
		t.Fatal("bad pin")
	}
	workers["a"]()
	result := make(chan error, 1)
	go func() { result <- p.Wait() }()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("expected worker loss")
		}
	case <-time.After(8 * time.Second):
		t.Fatal("lost worker was not reaped")
	}
	if nodes := h.Nodes(); nodes[0].Active != 0 || nodes[1].Active != 1 {
		t.Fatalf("counts after worker loss: %+v", nodes)
	}
	if err := sandbox.Stop(); err != nil {
		t.Fatal(err)
	}
}

func TestCredentials(t *testing.T) {
	t.Parallel()
	key := strings.Repeat("A", 32)
	if _, err := New(map[string]string{"a": key, "b": key}); err == nil {
		t.Fatal("duplicate token accepted")
	}
	h, err := New(map[string]string{"a": key})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	for _, path := range []string{"/v1/sessions", "/v1/exchange"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", path, nil))
		if w.Code != 401 {
			t.Fatalf("%s returned %d", path, w.Code)
		}
	}
	if err := Run(t.Context(), "http://example.org", key, core.Node{}, nil); err == nil {
		t.Fatal("plaintext endpoint accepted")
	}
}

func TestPostgresConfigRejected(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, dsn string }{
		{"empty", " "}, {"malformed", "postgres://token-private@%"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, err := NewPostgres(t.Context(), nil, tc.dsn)
			if h != nil || err == nil || strings.Contains(err.Error(), "token-private") {
				t.Fatal("invalid PostgreSQL configuration was accepted or disclosed")
			}
		})
	}
}

func TestSharedCapacity(t *testing.T) {
	if !validCapacity(core.Node{Shared: true, Capacity: 1024}) {
		t.Fatal("shared capacity rejected")
	}
	for _, node := range []core.Node{{Capacity: 257}, {Shared: true, Capacity: 1025}, {Shared: true, Capacity: 257, Templates: []string{"sh"}}, {Shared: true, Capacity: 257, BerthBindings: map[string]string{"a": "machine_test"}}} {
		if validCapacity(node) {
			t.Fatal("unexpected capacity", node)
		}
	}
}
