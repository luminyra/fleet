package manager

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/fleet/internal/adapter/persistence"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/fleet/internal/domain/task"
	"github.com/luminyra/wake"
)

// runtime is a scripted executor of agents. It fails the test if an agent
// runs twice at once.
type runtime struct {
	t       *testing.T
	mu      sync.Mutex
	refuse  error
	silent  bool // processes never become ready
	starts  map[string]int
	procs   map[string]*child
	prompts int
	busy    int
	peak    int
	delay   time.Duration
}

type child struct {
	r    *runtime
	id   string
	emit func(core.Event)
	exit chan error
}

func newRuntime(t *testing.T) *runtime {
	return &runtime{t: t, starts: map[string]int{}, procs: map[string]*child{}}
}

func (r *runtime) start(id string, _ core.Config, emit func(core.Event)) (core.Process, error) {
	r.mu.Lock()
	r.starts[id]++
	r.busy++
	r.peak = max(r.peak, r.busy)
	refuse, silent := r.refuse, r.silent
	r.mu.Unlock()
	time.Sleep(r.delay)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.busy--
	if refuse != nil {
		return nil, refuse
	}
	if r.procs[id] != nil {
		r.t.Errorf("agent %s started twice", id)
	}
	c := &child{r, id, emit, make(chan error, 1)}
	r.procs[id] = c
	if !silent {
		go emit(core.Event{Type: "ready", Session: "s"})
	}
	return c, nil
}

func (c *child) end(err error) {
	c.r.mu.Lock()
	defer c.r.mu.Unlock()
	if c.r.procs[c.id] == c {
		delete(c.r.procs, c.id)
		c.exit <- err
	}
}
func (c *child) PID() int                     { return 42 }
func (c *child) Prompt(string) error          { c.r.mu.Lock(); defer c.r.mu.Unlock(); c.r.prompts++; return nil }
func (c *child) Abort() error                 { c.emit(core.Event{Type: "run.aborted"}); return nil }
func (c *child) Stop() error                  { c.end(nil); return nil }
func (c *child) Wait() error                  { return <-c.exit }
func (c *child) Sample() (core.Sample, error) { return core.Sample{}, errors.ErrUnsupported }

func (r *runtime) running() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var ids []string
	for id := range r.procs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (r *runtime) count(id string) int { r.mu.Lock(); defer r.mu.Unlock(); return r.starts[id] }

func (r *runtime) set(refuse error, silent bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refuse, r.silent = refuse, silent
}

// reconcile runs the reconciler until the returned function is called.
func reconcile(t *testing.T, m *Manager) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- m.Reconcile(ctx) }()
	return sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}

// crash abandons a manager without a shutdown. Its processes are gone for the
// next one; the returned function lets the goroutines of this one end.
func crash(t *testing.T, m *Manager, r *runtime) (bury func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	lost := r.procs
	r.procs = map[string]*child{}
	return func() {
		for _, c := range lost {
			c.exit <- errors.New("killed")
		}
		synctest.Wait()
		must(t, m.localHistory.Close())
	}
}

func openManager(t *testing.T, dir string, r *runtime) *Manager {
	t.Helper()
	m, err := New(dir, r.start)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func create(t *testing.T, m *Manager, names ...string) (ids []string) {
	t.Helper()
	for _, name := range names {
		a, err := m.Create(core.Config{Name: name})
		must(t, err)
		ids = append(ids, a.ID)
	}
	return ids
}

func TestRestartAfterCoordinator(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, r := t.TempDir(), newRuntime(t)
		m := openManager(t, dir, r)
		ids := create(t, m, "busy", "stopped", "never started", "refused")
		busy, stopped, never, refused := ids[0], ids[1], ids[2], ids[3]
		must(t, m.Action(busy, "start", ""))
		must(t, m.Action(stopped, "start", ""))
		r.set(agent.ErrNoWorker, false)
		if err := m.Action(refused, "start", ""); !errors.Is(err, agent.ErrNoWorker) {
			t.Fatal(err)
		}
		r.set(nil, false)
		synctest.Wait()
		must(t, m.Action(busy, "prompt", "work"))
		must(t, m.Action(stopped, "stop", ""))
		bury := crash(t, m, r)

		m2 := openManager(t, dir, r)
		a, err := m2.Get(busy)
		must(t, err)
		if a.Status != "stopped" || a.Desired != "running" || a.Recovery == nil || a.Recovery.State != "waiting" || a.Recovery.Reason != "coordinator_restarted" {
			t.Fatalf("restored: %+v %+v", a, a.Recovery)
		}
		stop := reconcile(t, m2)
		time.Sleep(time.Second)
		if got := r.running(); len(got) != 0 {
			t.Fatal("started while the previous coordinator may still stop its agents", got)
		}
		time.Sleep(10 * time.Second)
		if got := r.running(); !slices.Equal(got, []string{busy}) {
			t.Fatalf("running %v, want only %s", got, busy)
		}
		if a, _ := m2.Get(busy); a.Status != "running" || a.Recovery != nil {
			t.Fatalf("recovered: %+v %+v", a, a.Recovery)
		}
		if a, _ := m2.Get(never); a.Desired != "stopped" || a.Recovery != nil {
			t.Fatalf("untouched agent: %+v", a)
		}
		if a, _ := m2.Get(refused); a.Desired != "stopped" {
			t.Fatal("a refused start took effect later")
		}
		if r.prompts != 1 {
			t.Fatal("interrupted run was repeated")
		}
		page, err := m2.TaskHistory(t.Context(), task.Query{})
		if err != nil || len(page.Items) != 1 || page.Items[0].Status != task.Interrupted {
			t.Fatal(page, err)
		}
		audit, err := m2.QueryAudit(t.Context(), agent.AuditQuery{AgentID: busy, Action: "agent.start"})
		if err != nil || len(audit.Items) != 2 || audit.Items[0].ActorID != "fleet" {
			t.Fatalf("%+v %v", audit, err)
		}
		stop()
		must(t, m2.Close())
		// After a clean end the next one need not wait.
		m3 := openManager(t, dir, r)
		stop = reconcile(t, m3)
		synctest.Wait()
		if got := r.running(); !slices.Equal(got, []string{busy}) {
			t.Fatal(got)
		}
		stop()
		must(t, m3.Close())
		bury()
	})
}

func TestRestartAfterExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRuntime(t)
		m := openManager(t, t.TempDir(), r)
		defer m.Close()
		stop := reconcile(t, m)
		defer stop()
		id := create(t, m, "agent")[0]
		must(t, m.Action(id, "start", ""))
		synctest.Wait()
		// A worker that goes away takes its agents along.
		r.mu.Lock()
		lost := r.procs[id]
		r.mu.Unlock()
		r.set(agent.ErrNoWorker, false)
		lost.end(errors.New("remote process unavailable"))
		time.Sleep(3 * time.Hour)
		a, err := m.Get(id)
		must(t, err)
		if a.Status != "failed" || a.Recovery == nil || a.Recovery.State != "waiting" || a.Recovery.Reason != "no_worker" || a.Recovery.NextAt == nil {
			t.Fatalf("%+v %+v", a, a.Recovery)
		}
		if !slices.ContainsFunc(a.Events, func(e core.Event) bool { return strings.Contains(e.Text, "remote process") }) || len(a.Events) > 8 {
			t.Fatalf("waiting for a worker replaced the history: %d events", len(a.Events))
		}
		if n := r.count(id); n < 100 || n > 400 {
			t.Fatalf("%d attempts in three hours", n)
		}
		r.set(nil, false)
		time.Sleep(2 * time.Minute)
		if a, _ := m.Get(id); a.Status != "running" {
			t.Fatal(a.Status)
		}

		// One that keeps failing is left to an operator.
		r.set(nil, true)
		before := r.count(id)
		for range 200 {
			r.mu.Lock()
			c := r.procs[id]
			r.mu.Unlock()
			if c != nil {
				c.end(errors.New("crashed"))
			}
			time.Sleep(time.Minute)
		}
		a, err = m.Get(id)
		must(t, err)
		if n := r.count(id) - before; n < 5 || n > 8 || a.Recovery == nil || a.Recovery.State != "suspended" || a.Recovery.Reason != "exited" {
			t.Fatalf("%d restarts, %+v", n, a.Recovery)
		}
		r.set(nil, false)
		must(t, m.Action(id, "start", ""))
		synctest.Wait()
		if a, _ := m.Get(id); a.Status != "running" || a.Recovery != nil {
			t.Fatalf("%+v", a)
		}
		// Stopping one that is down keeps it down.
		r.set(agent.ErrNoWorker, false)
		r.mu.Lock()
		c := r.procs[id]
		r.mu.Unlock()
		c.end(errors.New("crashed"))
		time.Sleep(time.Second)
		must(t, m.Action(id, "stop", ""))
		r.set(nil, false)
		time.Sleep(time.Hour)
		if a, _ := m.Get(id); len(r.running()) != 0 || a.Desired != "stopped" || a.Recovery != nil {
			t.Fatalf("%+v", a)
		}
		if err := m.Action(id, "stop", ""); !errors.Is(err, ErrConflict) {
			t.Fatal(err)
		}
	})
}

func TestReconcileConcurrency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, r := t.TempDir(), newRuntime(t)
		m := openManager(t, dir, r)
		names := make([]string, 60)
		for i := range names {
			names[i] = fmt.Sprintf("agent-%02d", i)
		}
		ids := create(t, m, names...)
		for _, id := range ids {
			must(t, m.Action(id, "start", ""))
		}
		must(t, m.Close())
		m = openManager(t, dir, r)
		defer m.Close()
		r.mu.Lock()
		r.peak, r.delay = 0, 2*time.Second
		r.mu.Unlock()
		stop := reconcile(t, m)
		defer stop()
		time.Sleep(500 * time.Millisecond)
		first := m.due(time.Now())
		// An operator who stops an agent that is being started gets that.
		var starting string
		for _, id := range ids {
			if a, _ := m.Get(id); a.Status == "starting" {
				starting = id
				break
			}
		}
		if starting == "" || slices.Contains(first, starting) {
			t.Fatal("nothing in progress")
		}
		if err := m.Action(starting, "start", ""); !errors.Is(err, ErrConflict) {
			t.Fatal("double start", err)
		}
		must(t, m.Action(starting, "stop", ""))
		time.Sleep(time.Minute)
		if got := r.running(); len(got) != len(ids)-1 || slices.Contains(got, starting) {
			t.Fatalf("%d agents run", len(got))
		}
		if r.peak > recoveryParallel || r.peak < 2 {
			t.Fatalf("%d starts at once", r.peak)
		}
	})
}

// A worker that is cut off may run its agents longer than a dead coordinator.
func TestSettleRemote(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, r := t.TempDir(), newRuntime(t)
		m := openManager(t, dir, r)
		a, err := m.Create(core.Config{Name: "remote", Node: "auto"})
		must(t, err)
		must(t, m.Action(a.ID, "start", ""))
		synctest.Wait()
		bury := crash(t, m, r)
		m = openManager(t, dir, r)
		stop := reconcile(t, m)
		time.Sleep(20 * time.Second)
		if len(r.running()) != 0 {
			t.Fatal("started while a worker may still hold the agent")
		}
		time.Sleep(10 * time.Second)
		if len(r.running()) != 1 {
			t.Fatal("not started")
		}
		stop()
		must(t, m.Close())
		bury()
	})
}

// A stop works without the database, and is stored once that is back.
func TestStopDuringOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, r := t.TempDir(), newRuntime(t)
		m := openManager(t, dir, r)
		id := create(t, m, "agent")[0]
		must(t, m.Action(id, "start", ""))
		synctest.Wait()
		rename := func(from, to string) {
			t.Helper()
			_, err := m.localHistory.Exec(t.Context(), "ALTER TABLE "+from+" RENAME TO "+to)
			must(t, err)
		}
		rename("fleet_agent_desired", "away")
		must(t, m.Action(id, "stop", ""))
		if len(r.running()) != 0 {
			t.Fatal("still running")
		}
		rename("away", "fleet_agent_desired")
		stop := reconcile(t, m)
		time.Sleep(5 * time.Second)
		stop()
		desired, err := m.controls.LoadDesired(t.Context())
		if err != nil || desired[id] != "stopped" {
			t.Fatal(desired, err)
		}
		must(t, m.Close())
	})
}

// An earlier version does not record what operators ask for.
func TestDesiredStateAfterDowngrade(t *testing.T) {
	dir, r := t.TempDir(), newRuntime(t)
	m := openManager(t, dir, r)
	id := create(t, m, "agent")[0]
	must(t, m.Action(id, "start", ""))
	if _, err := m.localHistory.Exec(t.Context(), "UPDATE fleet_control_owner SET owner='v0.7.0'"); err != nil {
		t.Fatal(err)
	}
	_ = m.Close() // no longer the owner
	m = openManager(t, dir, r)
	defer m.Close()
	if a, err := m.Get(id); err != nil || a.Desired != "stopped" || len(m.due(time.Now())) != 0 {
		t.Fatalf("%+v %v", a, err)
	}
}

// A save that hangs holds up other edits only.
func TestEditDoesNotBlock(t *testing.T) {
	r := newRuntime(t)
	m := openManager(t, t.TempDir(), r)
	defer m.Close()
	ids := create(t, m, "edited", "other")
	// The audit of the save needs the database's only connection.
	held, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- m.localHistory.Tx(context.Background(), func(context.Context) error { close(held); <-release; return nil })
	}()
	<-held
	edit := make(chan error, 2)
	go func() { _, err := m.Update(ids[0], core.Config{Name: "new"}); edit <- err }()
	deadline := time.Now().Add(5 * time.Second)
	for reserved := false; !reserved; time.Sleep(time.Millisecond) {
		if m.mu.TryLock() {
			reserved = m.agents[ids[0]].command
			m.mu.Unlock()
		}
		if time.Now().After(deadline) {
			close(release)
			t.Fatal("a save holds the lock of live state")
		}
	}
	listed := make(chan struct{})
	go func() { m.List(); close(listed) }()
	select {
	case <-listed:
	case <-time.After(time.Second):
		t.Error("an edit blocks reads")
	}
	if err := m.Action(ids[0], "start", ""); !errors.Is(err, ErrConflict) {
		t.Error("started during an edit", err)
	}
	close(release)
	must(t, errors.Join(<-done, <-edit))
	if a, _ := m.Get(ids[0]); a.Name != "new" {
		t.Fatal(a)
	}
}

func TestResumeBatch(t *testing.T) {
	for _, action := range []string{"start", "stop"} {
		t.Run(action, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dir, r := t.TempDir(), newRuntime(t)
				m := openManager(t, dir, r)
				names := make([]string, 100)
				for i := range names {
					names[i] = fmt.Sprintf("agent-%03d", i)
				}
				ids := create(t, m, names...)
				slices.Sort(ids)
				if action == "stop" {
					for _, id := range ids {
						must(t, m.Action(id, "start", ""))
					}
				}
				synctest.Wait()
				ctx := wake.WithOrigin(t.Context(), wake.Origin{Actor: wake.UserActor("operator")})
				p, err := m.PreviewBatch(ctx, agent.BatchSelection{Action: action, All: true})
				if err != nil || p.Total != 100 {
					t.Fatal(p, err)
				}
				// Crash after the batch had dealt with two agents. One of
				// the others was edited since.
				m.batches.mu.Lock()
				m.batches.draining = true
				m.batches.mu.Unlock()
				b, err := m.SubmitBatch(ctx, p.Token)
				must(t, err)
				must(t, m.Action(ids[0], action, ""))
				must(t, m.controls.SaveResults(ctx, b.ID, []agent.BatchResult{{AgentID: ids[0]}, {AgentID: ids[1], Code: "no_worker"}}))
				bury := crash(t, m, r)
				configs := agent.Definitions{}
				for _, id := range ids {
					a, _ := m.Get(id)
					configs[id] = toDomainConfig(a.Config)
				}
				edited := configs[ids[2]]
				edited.Model = "another"
				configs[ids[2]] = edited
				must(t, persistence.WriteCatalogFile(dir, configs))

				before := map[string]int{}
				for _, id := range ids {
					before[id] = r.count(id)
				}
				r.set(agent.ErrNoWorker, false)
				m2 := openManager(t, dir, r)
				if v := m2.Batches()[0]; !v.Active() || v.Succeeded != 1 || v.Failed != 1 {
					t.Fatalf("restored %+v", v)
				}
				stop := reconcile(t, m2)
				time.Sleep(10 * time.Second) // workers are still reconnecting
				r.set(nil, false)
				time.Sleep(3 * time.Minute)
				d, err := m2.BatchDetails(b.ID, 0, 100)
				must(t, err)
				if d.Batch.Status != "completed" || d.Batch.Succeeded != 98 || d.Batch.Failed != 2 || len(d.Skipped) != 0 {
					t.Fatalf("continued: %+v", d)
				}
				if !slices.Contains(d.Failures, agent.BatchFailure{AgentID: ids[2], Code: "conflict"}) {
					t.Fatalf("edited agent was not refused: %+v", d.Failures)
				}
				want := map[string]int{"start": 98, "stop": 2}[action] // those the batch may not touch stay as they were
				if got := r.running(); len(got) != want {
					t.Fatalf("%d agents run, want %d", len(got), want)
				}
				if action == "stop" {
					for _, id := range ids[3:] {
						if r.count(id) != before[id] {
							t.Fatal("an agent of the stop batch was started first")
						}
					}
				}
				audit, err := m2.QueryAudit(ctx, agent.AuditQuery{AgentID: ids[50], ActorID: "operator", Action: "agent." + action})
				if err != nil || action == "start" && len(audit.Items) == 0 {
					t.Fatalf("operator lost: %+v %v", audit, err)
				}
				stop()
				must(t, m2.Close())
				m3 := openManager(t, dir, r)
				if v := m3.Batches()[0]; v.Status != "completed" || v.Succeeded != 98 {
					t.Fatalf("%+v", v)
				}
				must(t, m3.Close())
				bury()
			})
		})
	}
}

// What a canceled batch did not reach is listed, also after a restart.
func TestCanceledBatchListsRest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, r := t.TempDir(), newRuntime(t)
		r.delay = time.Second
		m := openManager(t, dir, r)
		ids := create(t, m, slices.Repeat([]string{"agent"}, 50)...)
		b := submitAll(t, m, len(ids))
		time.Sleep(500 * time.Millisecond)
		must(t, m.CancelBatch(t.Context(), b.ID))
		m.batches.wg.Wait()
		check := func(m *Manager) {
			t.Helper()
			d, err := m.BatchDetails(b.ID, 0, 100)
			must(t, err)
			if d.Batch.Status != "canceled" || d.Batch.Succeeded != batchParallel || len(d.Skipped) != len(ids)-batchParallel {
				t.Fatalf("%+v with %d skipped", d.Batch, len(d.Skipped))
			}
			for _, id := range d.Skipped {
				if r.count(id) != 0 {
					t.Fatal("listed an agent that was started")
				}
			}
			if d, _ := m.BatchDetails(b.ID, len(ids)-batchParallel-1, 100); len(d.Skipped) != 1 {
				t.Fatal("skipped agents are not paged")
			}
		}
		check(m)
		must(t, m.Close())
		m = openManager(t, dir, r)
		check(m)
		must(t, m.Close())
	})
}

// A shutdown leaves the rest of a batch to the next coordinator.
func TestBatchAcrossShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, r := t.TempDir(), newRuntime(t)
		r.delay = time.Second
		m := openManager(t, dir, r)
		ids := create(t, m, slices.Repeat([]string{"agent"}, 50)...)
		b := submitAll(t, m, len(ids))
		time.Sleep(500 * time.Millisecond)
		must(t, m.Close())
		m = openManager(t, dir, r)
		stop := reconcile(t, m)
		time.Sleep(time.Minute)
		d, err := m.BatchDetails(b.ID, 0, 100)
		must(t, err)
		if d.Batch.Status != "completed" || d.Batch.Succeeded != len(ids) || len(r.running()) != len(ids) {
			t.Fatalf("%+v, %d run", d, len(r.running()))
		}
		stop()
		must(t, m.Close())
	})
}
