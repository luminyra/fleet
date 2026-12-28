package api_test

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/fleet/internal/api"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/manager"
)

type historyProcess struct {
	emit func(core.Event)
	exit chan struct{}
}

func (*historyProcess) PID() int { return 32 }
func (p *historyProcess) Prompt(string) error {
	p.emit(core.Event{Type: "run.started"})
	p.emit(core.Event{Type: "assistant.message", Text: "private assistant response"})
	p.emit(core.Event{Type: "run.completed"})
	return nil
}
func (*historyProcess) Abort() error                 { return nil }
func (p *historyProcess) Stop() error                { close(p.exit); return nil }
func (p *historyProcess) Wait() error                { <-p.exit; return nil }
func (*historyProcess) Sample() (core.Sample, error) { return core.Sample{At: time.Now()}, nil }

func readHistory(t *testing.T, h http.Handler, path string) ([]map[string]any, string) {
	t.Helper()
	raw := call(t, h, "GET", path, "", 200)
	if strings.Contains(raw, "private prompt") || strings.Contains(raw, "private assistant") || strings.Contains(raw, "local-test") {
		t.Fatal("history exposed private content")
	}
	var result struct {
		Items      []map[string]any
		NextCursor string
	}
	if err := json.Unmarshal([]byte(raw), &result); err != nil || result.Items == nil {
		t.Fatalf("expected an items array: %v", err)
	}
	return result.Items, result.NextCursor
}

func TestOperatorHistoryAfterRestart(t *testing.T) {
	dir := t.TempDir()
	workspace, err := api.Directory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var proc *historyProcess
	open := func() (*manager.Manager, http.Handler) {
		m, err := manager.New(dir, func(_ string, _ core.Config, emit func(core.Event)) (core.Process, error) {
			proc = &historyProcess{emit: emit, exit: make(chan struct{})}
			return proc, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		s := &api.Server{Manager: m, Root: workspace, Token: "local-test", Models: []string{"test-model"}}
		return m, s.Handler()
	}
	m, h := open()
	t.Cleanup(func() {
		if m != nil {
			_ = m.Close()
		}
	})
	for _, p := range []string{"tasks", "audit"} {
		rows, _ := readHistory(t, h, p)
		if len(rows) != 0 {
			t.Fatal("new store not empty", p)
		}
		for _, suffix := range []string{"?limit=0", "?limit=101", "?limit=oops", "?limit=2&limit=3", "?cursor=invalid", "?unexpected=1"} {
			call(t, h, "GET", p+suffix, "", 400)
		}
		call(t, h, "POST", p, "", 405)
	}
	var a core.Agent
	if err = json.Unmarshal([]byte(call(t, h, "POST", "agents", config("Example", workspace, "test-model"), 201)), &a); err != nil {
		t.Fatal(err)
	}
	base := "agents/" + a.ID
	call(t, h, "POST", base+"/start", "", 204)
	proc.emit(core.Event{Type: "ready"})
	for range 2 {
		call(t, h, "POST", base+"/prompt", `{"text":"private prompt"}`, 204)
	}
	call(t, h, "POST", base+"/stop", "", 204)
	call(t, h, "DELETE", base, "", 204)
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	m = nil
	m, h = open()
	tasks := "tasks?agent=" + a.ID + "&status=completed&limit=1"
	first, next := readHistory(t, h, tasks)
	if len(first) != 1 || next == "" || first[0]["agentId"] != a.ID || first[0]["finishedAt"] == nil {
		t.Fatal("missing completed task/page")
	}
	second, more := readHistory(t, h, tasks+"&cursor="+url.QueryEscape(next))
	if len(second) != 1 || more != "" || second[0]["id"] == first[0]["id"] {
		t.Fatal("invalid next task page")
	}
	aud := "audit?actor=local&action=agent.prompt&outcome=success&agent=" + a.ID + "&limit=1"
	first, next = readHistory(t, h, aud)
	if len(first) != 1 || next == "" || first[0]["actorKind"] != "system" {
		t.Fatal("missing Wake operation/page")
	}
	second, more = readHistory(t, h, aud+"&cursor="+url.QueryEscape(next))
	if len(second) != 1 || more != "" || second[0]["id"] == first[0]["id"] {
		t.Fatal("invalid next audit page")
	}
	rows, _ := readHistory(t, h, "audit?actor=another-operator")
	if len(rows) != 0 {
		t.Fatal("operator filter was ignored")
	}
	call(t, h, "GET", "tasks?status=not-a-status", "", 400)
}
func TestHistorySourceUnavailable(t *testing.T) {
	s := &api.Server{Token: "local-test"}
	h := s.Handler()
	for _, p := range []string{"tasks", "audit"} {
		call(t, h, "GET", p, "", 503)
	}
}
