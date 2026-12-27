package manager_test

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/manager"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type fake struct {
	emit func(core.Event)
	exit chan error
}

func (p *fake) PID() int { return 42 }
func (p *fake) Prompt(text string) error {
	p.emit(core.Event{Type: "user.message", Text: text})
	return nil
}
func (p *fake) Abort() error { p.emit(core.Event{Type: "run.aborted"}); return nil }
func (p *fake) Stop() error  { p.exit <- nil; return nil }
func (p *fake) Wait() error  { return <-p.exit }
func (p *fake) Sample() (core.Sample, error) {
	return core.Sample{At: time.Now(), RSS: 56, Processes: 1}, nil
}

func TestAction(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var proc *fake
		dir := t.TempDir()
		m, err := manager.New(dir, func(_ string, _ core.Config, emit func(core.Event)) (core.Process, error) {
			proc = &fake{emit, make(chan error, 1)}
			return proc, nil
		})
		check(t, err)
		defer m.Close()
		a, err := m.Create(core.Config{Name: "agent"})
		check(t, err)
		state := func(want string) core.Agent {
			t.Helper()
			synctest.Wait()
			got, err := m.Get(a.ID)
			check(t, err)
			if got.Status != want {
				t.Fatalf("got %s, want %s", got.Status, want)
			}
			return got
		}
		action := func(name string) { t.Helper(); check(t, m.Action(a.ID, name, "hello")) }
		action("start")
		state("starting")
		if !errors.Is(m.Action(a.ID, "prompt", "early"), manager.ErrConflict) {
			t.Fatal("prompt accepted before ready")
		}
		if !errors.Is(m.Delete(a.ID), manager.ErrConflict) {
			t.Fatal("deleted live agent")
		}
		proc.emit(core.Event{Type: "ready", Session: "session1"})
		if got := state("running"); got.Session != "session1" || got.PID != 42 || got.StartedAt == nil {
			t.Fatal(got)
		}
		action("prompt")
		state("busy")
		if !errors.Is(m.Action(a.ID, "prompt", "again"), manager.ErrConflict) {
			t.Fatal("concurrent prompt accepted")
		}
		action("abort")
		state("running")
		action("prompt")
		proc.emit(core.Event{Type: "run.completed", Input: 10, Output: 2})
		state("running")
		time.Sleep(365 * time.Second)
		for range 123 {
			proc.emit(core.Event{Type: "tool.started"})
		}
		proc.emit(core.Event{Type: "assistant.message", Text: strings.Repeat("好", 8000)})
		got := state("running")
		if len(got.Samples) != 120 || len(got.Events) != 120 {
			t.Fatal("unbounded or missing history")
		}
		if msg := got.Events[119].Text; !utf8.ValidString(msg) || !strings.HasSuffix(msg, "…") {
			t.Fatal("bad truncation")
		}
		got.Samples[119].RSS = 0
		got.Events[0].Text = "changed"
		*got.StartedAt = time.Time{}
		if v := m.List()[0]; len(v.Events) != 0 || len(v.Samples) != 1 || v.Samples[0].RSS != 56 || v.StartedAt.IsZero() {
			t.Fatal(v)
		}
		if state("running").Events[0].Text != "" {
			t.Fatal("shared history")
		}
		old := proc
		action("restart")
		old.emit(core.Event{Type: "ready", Session: "old"})
		state("starting")
		proc.exit <- errors.New("crashed")
		if got := state("failed"); got.PID != 0 || got.StartedAt != nil {
			t.Fatal(got)
		}
		action("start")
		action("stop")
		state("stopped")
		updated, err := m.Update(a.ID, core.Config{Name: "agent", Workspace: "elsewhere"})
		check(t, err)
		if len(updated.Events) != 0 || len(updated.Samples) != 0 || updated.Session != "" {
			t.Fatal("history crosses workspace boundary")
		}
		action("start")
		check(t, m.Close())
		state("stopped")
		if !errors.Is(m.Action(a.ID, "start", ""), manager.ErrConflict) {
			t.Fatal("started after shutdown")
		}
	})
}

func TestConcurrentLaunch(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{})
	release := make(chan struct{})
	m, err := manager.New(t.TempDir(), func(string, core.Config, func(core.Event)) (core.Process, error) {
		close(entered)
		<-release
		return nil, errors.New("launch failed")
	})
	check(t, err)
	a, err := m.Create(core.Config{})
	check(t, err)
	var wg sync.WaitGroup
	result := make(chan error, 1)
	go func() { result <- m.Action(a.ID, "start", "") }()
	<-entered
	for range 12 {
		wg.Go(func() {
			if !errors.Is(m.Action(a.ID, "start", ""), manager.ErrConflict) {
				t.Error("duplicate start")
			}
			if _, err := m.Update(a.ID, core.Config{}); !errors.Is(err, manager.ErrConflict) {
				t.Error("edited launching agent")
			}
			_ = m.List()
		})
	}
	wg.Wait()
	close(release)
	if <-result == nil {
		t.Fatal("unexpected success")
	}
	if m.List()[0].Status != "failed" {
		t.Fatal(m.List())
	}
}
