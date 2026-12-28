package manager_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/domain/task"
	"github.com/luminyra/fleet/internal/manager"
)

type taskProcess struct {
	*fake
	reject bool
}

func (p *taskProcess) Prompt(s string) error {
	if p.reject {
		return errors.New("private dispatch error")
	}
	return p.fake.Prompt(s)
}

func TestDurableTaskLifecycle(t *testing.T) {
	dir := t.TempDir()
	var p *taskProcess
	m, err := manager.New(dir, func(_ string, _ core.Config, emit func(core.Event)) (core.Process, error) {
		p = &taskProcess{fake: &fake{emit: emit, exit: make(chan error, 1)}}
		return p, nil
	})
	check(t, err)
	a, err := m.Create(core.Config{Name: "my-agent", Model: "model"})
	check(t, err)
	act := func(action string) { t.Helper(); check(t, m.Action(a.ID, action, "private prompt")) }
	read := func(status string) task.Page {
		t.Helper()
		pg, err := m.TaskHistory(t.Context(), task.Query{Agent: a.ID, Status: status})
		check(t, err)
		return pg
	}
	act("start")
	p.emit(core.Event{Type: "ready", Session: "private session"})
	act("prompt")
	if len(read(task.Running).Items) != 1 {
		t.Fatal("no running record")
	}
	if !errors.Is(m.Action(a.ID, "prompt", "conflicting"), manager.ErrConflict) {
		t.Fatal("accepted concurrent prompt")
	}
	p.emit(core.Event{Type: "assistant.message", Text: "private output"})
	p.emit(core.Event{Type: "run.completed"})
	act("prompt")
	act("abort")
	act("prompt")
	p.emit(core.Event{Type: "run.failed", Text: "private failure"})
	p.reject = true
	if m.Action(a.ID, "prompt", "private prompt") == nil {
		t.Fatal("expected dispatch error")
	}
	p.reject = false
	act("prompt")
	act("stop")
	check(t, m.Delete(a.ID))
	check(t, m.Close())
	m, err = manager.New(dir, nil)
	check(t, err)
	defer m.Close()
	for status, count := range map[string]int{task.Running: 0, task.Completed: 1, task.Aborted: 1, task.Failed: 2, task.Interrupted: 1} {
		if got := len(read(status).Items); got != count {
			t.Fatalf("%s=%d want %d", status, got, count)
		}
	}
	records := read("")
	encoded, err := json.Marshal(records)
	check(t, err)
	if strings.Contains(string(encoded), "private") {
		t.Fatal("task history contains private content")
	}
	if len(records.Items) != 5 || records.Items[0].AgentName != "my-agent" {
		t.Fatal(records)
	}
}
