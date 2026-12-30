package runner

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/keel"
	"github.com/luminyra/keel/keeltest"
)

func TestSharedAbort(t *testing.T) {
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error(err)
			return
		}
		entered <- struct{}{}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer srv.Close()
	defer close(release)
	t.Setenv("ANTHROPIC_API_KEY", "fixture")
	t.Setenv("ANTHROPIC_BASE_URL", srv.URL)
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	start := Shared(t.TempDir(), 1, nil)
	open := func(id string) (core.Process, chan string) {
		done := make(chan string, 4)
		p, err := start(id, core.Config{Model: "anthropic/test", Workspace: dir}, func(e core.Event) {
			switch e.Type {
			case "run.completed", "run.aborted", "run.failed":
				done <- e.Type
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := p.Stop(); err != nil {
				t.Error(err)
			}
			if err := p.Wait(); err != nil {
				t.Error(err)
			}
		})
		if p.PID() != os.Getpid() {
			t.Fatal("unexpected subprocess")
		}
		if err := p.Prompt("hello"); err != nil {
			t.Fatal(err)
		}
		return p, done
	}
	wait := func(done chan string) {
		select {
		case kind := <-done:
			if kind != "run.aborted" {
				t.Fatal(kind)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("abort timeout")
		}
	}
	a, first := open("first")
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("model timeout")
	}
	if a.Prompt("busy") == nil {
		t.Fatal("overlapping prompts")
	}
	b, second := open("second")
	if err := b.Abort(); err != nil {
		t.Fatal(err)
	}
	wait(second)
	if err := a.Abort(); err != nil {
		t.Fatal(err)
	}
	wait(first)
	if len(entered) != 0 {
		t.Fatal("queued prompt reached model")
	}
	if err := b.Prompt("retry"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("slot leaked")
	}
	if err := b.Stop(); err != nil {
		t.Fatal(err)
	}
	wait(second)
	if b.Prompt("stopped") == nil {
		t.Fatal("accepted after stop")
	}
}

type panicStore struct{ keel.Store }

func (panicStore) Load(context.Context, string) ([]keel.Entry, error) { panic("broken") }

// A panic fails one run. The process, its slots and the agent stay usable.
func TestSharedPanic(t *testing.T) {
	events := make(chan core.Event, 4)
	p := &sharedAgent{key: "s", slots: make(chan struct{}, 1), emit: func(e core.Event) { events <- e }, redact: strings.NewReplacer(), done: make(chan struct{})}
	p.agent.Model = keeltest.New(keeltest.Reply{Text: "answer"})
	p.agent.Store = panicStore{}
	for range 2 {
		if err := p.Prompt("hello"); err != nil {
			t.Fatal(err)
		}
		if e := <-events; e.Type != "run.failed" || strings.Contains(e.Text, "broken") {
			t.Fatalf("%+v", e)
		}
	}
	p.agent.Store = keel.NewMemoryStore()
	if err := p.Prompt("hello"); err != nil {
		t.Fatal(err)
	}
	for e := range events {
		if e.Type == "run.completed" {
			break
		}
		if e.Type == "run.failed" {
			t.Fatalf("%+v", e)
		}
	}
	if err := errors.Join(p.Stop(), p.Wait()); err != nil {
		t.Fatal(err)
	}
}

func TestSharedIsolation(t *testing.T) {
	t.Setenv("FLEET_BERTH_URL", "https://example.org")
	count := 0
	start := Shared(t.TempDir(), 1, func(string, core.Config, func(core.Event)) (core.Process, error) { count++; return nil, nil })
	for _, cfg := range []core.Config{{Template: "shell"}, {BerthMachineID: "machine_test"}} {
		if _, err := start("test", cfg, nil); err != nil {
			t.Fatal(err)
		}
	}
	if count != 2 {
		t.Fatal("isolated agents must use subprocesses")
	}
}
