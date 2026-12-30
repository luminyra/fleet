package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/crew"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/tide"
	_ "modernc.org/sqlite"
)

// wire carries exchanges to a hub in memory, so that a test can lose a
// request or its answer at a chosen point of virtual time.
type wire struct {
	h     *Hub
	fault func(n int) string
	mu    sync.Mutex
	n     int
	seqs  []int64
}

var errWire = errors.New("connection reset")

func (c *wire) RoundTrip(r *http.Request) (*http.Response, error) {
	body := new(bytes.Buffer)
	if _, err := body.ReadFrom(r.Body); err != nil {
		return nil, err
	}
	var in report
	if err := json.Unmarshal(body.Bytes(), &in); err != nil {
		return nil, err
	}
	c.mu.Lock()
	n := c.n
	c.n++
	c.seqs = append(c.seqs, in.Seq)
	c.mu.Unlock()
	fault := c.fault(n)
	w := httptest.NewRecorder()
	switch fault {
	case "refuse":
		return nil, errWire
	case "hang":
		<-r.Context().Done()
		return nil, r.Context().Err()
	case "", "lose":
		again := r.Clone(r.Context())
		again.Body = io.NopCloser(body)
		c.h.exchange(w, again, "east")
		if fault == "lose" {
			return nil, errWire
		}
	default:
		code, err := strconv.Atoi(fault)
		if err != nil {
			return nil, err
		}
		w.WriteHeader(code)
	}
	return w.Result(), nil
}

// scripted records its input and emits what the test asks for.
type scripted struct {
	*fake
	mu     sync.Mutex
	input  []string
	ended  time.Time
	output func(core.Event)
}

func (p *scripted) Prompt(text string) error {
	p.mu.Lock()
	p.input = append(p.input, text)
	p.mu.Unlock()
	p.output(core.Event{Type: "run.completed", Text: text})
	return nil
}

func (p *scripted) Stop() error {
	p.once.Do(func() { p.ended = time.Now(); close(p.stopped) })
	return nil
}

type session struct {
	hub    *Hub
	wire   *wire
	proc   *scripted
	remote *remote
	served chan error
	mu     sync.Mutex
	events []string
	mute   atomic.Bool // stops the heartbeats that renew the lease
}

// connect runs one agent on worker east until the test ends.
func connect(t *testing.T, resend, shared bool, fault func(int) string) *session {
	t.Helper()
	h, err := New(map[string]string{"east": strings.Repeat("A", 32)})
	if err != nil {
		t.Fatal(err)
	}
	o, err := h.crew.Open(t.Context(), "east", crew.Open{Info: []byte(`{"capacity":1,"models":["demo"]}`)})
	if err != nil {
		t.Fatal(err)
	}
	s := &session{hub: h, wire: &wire{h: h, fault: fault}, served: make(chan error, 1)}
	s.remote, err = h.reserve("a", core.Config{Node: "east", Model: "demo"}, func(e core.Event) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.events = append(s.events, e.Text)
	})
	if err != nil {
		t.Fatal(err)
	}
	b, err := h.crew.Poll(t.Context(), o.Session, 1, 0)
	if err != nil || len(b.Commands) != 1 {
		t.Fatal("poll", err)
	}
	var l launch
	if err := json.Unmarshal(b.Commands[0].Payload, &l); err != nil || !l.Resend {
		t.Fatalf("launch %+v, %v", l, err)
	}
	l.Resend = resend
	ref := crew.Ref{Kind: kind, ID: s.remote.id, Delivery: b.Commands[0].Delivery}
	if _, err := h.crew.Ack(t.Context(), o.Session, ref); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	var beats sync.WaitGroup
	beats.Go(func() {
		for ctx.Err() == nil {
			if !s.mute.Load() {
				_, _ = h.crew.Heartbeat(ctx, o.Session)
			}
			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
			}
		}
	})
	client := &http.Client{Transport: s.wire, Timeout: 6 * time.Second}
	idle := &http.Client{Transport: s.wire, Timeout: maxIdlePoll + 3*time.Second}
	ready := make(chan struct{})
	go func() {
		w := &crew.Worker{URL: "http://hub", Client: client, Header: make(http.Header)}
		s.served <- serve(ctx, w, idle, &crew.Job{Kind: kind, ID: ref.ID, Delivery: ref.Delivery}, l,
			func(_ string, _ core.Config, emit func(core.Event)) (core.Process, error) {
				s.proc = &scripted{fake: &fake{pid: 7, emit: emit, stopped: make(chan struct{})}, output: emit}
				close(ready)
				return s.proc, nil
			}, shared)
	}()
	<-ready
	t.Cleanup(func() {
		cancel()
		beats.Wait()
		_ = s.proc.Stop()
		if err := h.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

// Every request and every answer is lost at some point. Events and prompts
// must still arrive exactly once and in order.
func TestExchangeResend(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(fmt.Sprintf("shared=%v", shared), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				faults := []string{"", "lose", "refuse", "503", "", "lose", "hang", "500", "lose", ""}
				s := connect(t, true, shared, func(n int) string { return faults[n%len(faults)] })
				var want []string
				for i := range 40 {
					text := fmt.Sprintf("prompt %d", i)
					want = append(want, text)
					for s.remote.send("prompt", text) != nil {
						select {
						case <-s.remote.done:
							t.Fatalf("agent lost after %d prompts", i)
						default:
						}
					}
				}
				time.Sleep(20 * time.Second)
				s.proc.mu.Lock()
				defer s.proc.mu.Unlock()
				if !slices.Equal(s.proc.input, want) {
					t.Errorf("input %q", s.proc.input)
				}
				s.mu.Lock()
				defer s.mu.Unlock()
				if !slices.Equal(s.events, want) {
					t.Errorf("events %q", s.events)
				}
			})
		})
	}
}

// An unreachable hub ends the process within the lease. The hub frees the
// agent only after that, even though Crew's own lease can run out earlier.
func TestExchangeLeaseExpiry(t *testing.T) {
	for _, fault := range []string{"refuse", "hang", "503"} {
		t.Run(fault, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var down atomic.Bool
				s := connect(t, true, true, func(int) string {
					if down.Load() {
						return fault
					}
					return ""
				})
				<-s.remote.ready
				time.Sleep(20 * time.Second)
				down.Store(true)
				s.mute.Store(true)
				begin := time.Now()
				if err := <-s.served; !errors.Is(err, errLost) {
					t.Fatal(err)
				}
				if d := s.proc.ended.Sub(begin); d < 3*time.Second || d > leaseTTL+maxIdlePoll {
					t.Fatalf("process stopped after %v", d)
				}
				select {
				case <-s.remote.done:
					t.Fatal("agent was free before its process stopped")
				default:
				}
				<-s.remote.done
				if d := time.Since(s.proc.ended); d > leaseTTL {
					t.Fatalf("agent freed %v after its process stopped", d)
				}
			})
		})
	}
}

func TestExchangeDefiniteAnswer(t *testing.T) {
	for _, code := range []string{"404", "409", "410"} {
		t.Run(code, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := connect(t, true, false, func(n int) string {
					if n < 3 {
						return ""
					}
					return code
				})
				begin := time.Now()
				if err := <-s.served; !errors.Is(err, errLost) || s.proc.ended.IsZero() {
					t.Fatal("process outlived the command", err)
				}
				if d := time.Since(begin); d > 3*time.Second {
					t.Fatalf("stopped after %v", d)
				}
			})
		})
	}
}

// A hub that does not know Seq would apply a repeated report twice.
func TestExchangeOlderHub(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := connect(t, false, false, func(n int) string {
			if n < 5 {
				return ""
			}
			return "lose"
		})
		if err := s.remote.Prompt("once"); err != nil {
			t.Fatal(err)
		}
		if err := <-s.served; !errors.Is(err, errLost) {
			t.Fatal(err)
		}
		s.wire.mu.Lock()
		defer s.wire.mu.Unlock()
		if len(s.wire.seqs) != 6 || slices.Max(s.wire.seqs) != 0 {
			t.Fatalf("reports %v", s.wire.seqs)
		}
	})
}

// storeInSQLite moves an unused hub to a database that a test can break.
func storeInSQLite(t *testing.T, h *Hub) *cask.DB {
	t.Helper()
	db, err := cask.Open("sqlite", cask.PoolConfig{URL: filepath.Join(t.TempDir(), "crew.sqlite"), MaxOpenConns: 1}, cask.Config{Dialect: cask.SQLite})
	if err != nil {
		t.Fatal(err)
	}
	processes, err := tide.NewSQLStore(db, tide.SQLConfig{Table: "process"})
	if err != nil {
		t.Fatal(err)
	}
	executors, err := crew.NewSQLStore(db, crew.SQLConfig{Prefix: "crew_"})
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(processes.CreateTables(t.Context()), executors.CreateTables(t.Context())); err != nil {
		t.Fatal(err)
	}
	engine, err := tide.New(processes, tide.Config{Observe: h.observe})
	if err != nil {
		t.Fatal(err)
	}
	h.crew, err = crew.New(crew.Config{Engine: engine, Store: executors, Kinds: []crew.Kind{{Name: kind}}, LeaseTTL: leaseTTL})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

// A database error is no answer: neither the exchange nor the watcher may
// take it for the end of the command.
func TestUnreadableCommand(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, err := New(map[string]string{"east": strings.Repeat("A", 32)})
		if err != nil {
			t.Fatal(err)
		}
		db := storeInSQLite(t, h)
		defer db.Close()
		defer h.Close()
		o, err := h.crew.Open(t.Context(), "east", crew.Open{Info: []byte(`{"capacity":1,"models":["demo"]}`)})
		if err != nil {
			t.Fatal(err)
		}
		p, err := h.reserve("a", core.Config{Node: "east", Model: "demo"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		b, err := h.crew.Poll(t.Context(), o.Session, 1, 0)
		if err != nil || len(b.Commands) != 1 {
			t.Fatal("poll", err)
		}
		ref := crew.Ref{Kind: kind, ID: p.id, Delivery: b.Commands[0].Delivery}
		if _, err := h.crew.Ack(t.Context(), o.Session, ref); err != nil {
			t.Fatal(err)
		}
		send := func(delivery int64) int {
			t.Helper()
			body, err := json.Marshal(report{ID: p.id, Delivery: delivery, PID: 1, NoWait: true, Seq: 1})
			if err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			h.exchange(w, httptest.NewRequest("POST", "/v1/exchange", bytes.NewReader(body)), "east")
			return w.Code
		}
		rename := func(from, to string) {
			t.Helper()
			if _, err := db.Exec(t.Context(), "ALTER TABLE "+from+" RENAME TO "+to); err != nil {
				t.Fatal(err)
			}
		}
		if code := send(ref.Delivery); code != 200 {
			t.Fatal(code)
		}
		rename("process", "away")
		time.Sleep(9 * time.Second) // the watcher has read in vain by now
		if code := send(ref.Delivery); code != 503 {
			t.Fatalf("unreadable command answered with %d", code)
		}
		select {
		case <-p.done:
			t.Fatal("unreadable command ended the agent")
		default:
		}
		rename("away", "process")
		if code := send(ref.Delivery); code != 200 {
			t.Fatal("agent lost after recovery", code)
		}
		if code := send(ref.Delivery + 1); code != 409 {
			t.Fatalf("other delivery answered with %d", code)
		}
	})
}
