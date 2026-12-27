// Package manager owns the Fleet catalog and supervises its Keel processes.
package manager

import (
	"context"
	"crypto/rand"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/luminyra/fleet/internal/core"
)

var (
	ErrNotFound = errors.New("agent not found")
	ErrConflict = errors.New("action unavailable in current state")
)

type Manager struct {
	dir   string
	pg    *postgresCatalog
	start core.Start

	// Shutdown excludes commands, but never blocks events from draining.
	gate   sync.RWMutex
	mu     sync.Mutex
	closed bool
	agents map[string]*entry
}

type entry struct {
	core.Agent
	command bool
	process core.Process
	done    chan struct{}
}

func (m *Manager) List() []core.Agent {
	m.mu.Lock()
	defer m.mu.Unlock()
	list := make([]core.Agent, 0, len(m.agents))
	for _, a := range m.agents {
		v := a.Agent
		v.Events = nil
		if len(v.Samples) > 0 {
			v.Samples = v.Samples[len(v.Samples)-1:]
		}
		list = append(list, snapshot(v))
	}
	slices.SortFunc(list, func(a, b core.Agent) int {
		if n := strings.Compare(a.Name, b.Name); n != 0 {
			return n
		}
		return strings.Compare(a.ID, b.ID)
	})
	return list
}

func snapshot(v core.Agent) core.Agent {
	v.Events = slices.Clone(v.Events)
	v.Samples = slices.Clone(v.Samples)
	if v.StartedAt != nil {
		at := *v.StartedAt
		v.StartedAt = &at
	}
	return v
}

func (m *Manager) Get(id string) (core.Agent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.agents[id]
	if a == nil {
		return core.Agent{}, ErrNotFound
	}
	return snapshot(a.Agent), nil
}

func (m *Manager) Create(c core.Config) (core.Agent, error) {
	return m.CreateContext(context.Background(), c)
}

func (m *Manager) CreateContext(ctx context.Context, c core.Config) (core.Agent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return core.Agent{}, ErrConflict
	}
	id := rand.Text()
	if err := m.save(ctx, id, &c); err != nil {
		return core.Agent{}, err
	}
	v := core.Agent{ID: id, Config: c, Status: "stopped"}
	m.agents[id] = &entry{Agent: v}
	return v, nil
}

func (m *Manager) Update(id string, c core.Config) (core.Agent, error) {
	return m.UpdateContext(context.Background(), id, c)
}

func (m *Manager) UpdateContext(ctx context.Context, id string, c core.Config) (core.Agent, error) {
	return m.change(ctx, id, &c)
}

func (m *Manager) Delete(id string) error {
	return m.DeleteContext(context.Background(), id)
}

func (m *Manager) DeleteContext(ctx context.Context, id string) error {
	_, err := m.change(ctx, id, nil)
	return err
}

func (m *Manager) change(ctx context.Context, id string, c *core.Config) (core.Agent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.agents[id]
	if a == nil {
		return core.Agent{}, ErrNotFound
	}
	if m.closed || a.command || a.process != nil {
		return core.Agent{}, ErrConflict
	}
	if err := m.save(ctx, id, c); err != nil {
		return core.Agent{}, err
	}
	if c == nil {
		delete(m.agents, id)
		return core.Agent{}, nil
	}
	if a.Workspace != c.Workspace || a.Model != c.Model || a.Node != c.Node || a.Template != c.Template {
		a.Agent = core.Agent{ID: id, Status: "stopped"}
	}
	a.Config = *c
	return snapshot(a.Agent), nil
}

// Action reserves one agent until the command has finished. Process I/O is
// outside mu: a child must always be able to emit events or exit.
func (m *Manager) Action(id, action, text string) error {
	return m.ActionContext(context.Background(), id, action, text)
}

func (m *Manager) ActionContext(ctx context.Context, id, action, text string) (err error) {
	m.gate.RLock()
	defer m.gate.RUnlock()
	m.mu.Lock()
	a := m.agents[id]
	if a == nil {
		m.mu.Unlock()
		return ErrNotFound
	}
	if m.closed || a.command {
		m.mu.Unlock()
		return ErrConflict
	}
	a.command = true
	p, status := a.process, a.Status
	m.mu.Unlock()
	defer func() { m.mu.Lock(); a.command = false; m.mu.Unlock() }()

	if m.pg != nil {
		switch action {
		case "start", "restart", "prompt", "stop", "abort":
			defer func() { m.pg.recordAction(ctx, id, action, err) }()
			// Stop and abort remain available during a database outage.
			if action != "stop" && action != "abort" && !m.pg.hub.Healthy(ctx) {
				return ErrCatalogUnavailable
			}
		}
	}
	switch action {
	case "start":
		if p == nil {
			return m.launch(a)
		}
	case "stop":
		if p != nil {
			return m.stop(a)
		}
	case "restart":
		if p != nil {
			if err := m.stop(a); err != nil {
				return err
			}
		}
		return m.launch(a)
	case "prompt":
		if status == "running" && p != nil {
			m.mu.Lock()
			if a.process == nil {
				m.mu.Unlock()
				return ErrConflict
			}
			a.Status = "busy"
			m.mu.Unlock()
			if err := p.Prompt(text); err != nil {
				m.mu.Lock()
				if a.Status == "busy" {
					a.Status = "running"
				}
				m.mu.Unlock()
				return err
			}
			return nil
		}
	case "abort":
		if status == "busy" && p != nil {
			return p.Abort()
		}
	}
	return ErrConflict
}

func (m *Manager) launch(a *entry) error {
	m.mu.Lock()
	done := make(chan struct{})
	a.done = done
	a.Status = "starting"
	a.Session, a.SandboxID, a.AssignedNode = "", "", ""
	if a.Node == "" {
		a.AssignedNode = "local"
	}
	a.Samples = nil
	a.record(core.Event{Type: "process.starting"})
	m.mu.Unlock()

	p, err := m.start(a.ID, a.Config, func(e core.Event) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if a.done != done {
			return
		}
		a.record(e)
		if e.AssignedNode != "" {
			a.AssignedNode = e.AssignedNode
		}
		if e.SandboxID != "" {
			a.SandboxID = e.SandboxID
		}
		if a.Status == "stopping" {
			return
		}
		switch e.Type {
		case "ready":
			a.Session = e.Session
			a.Status = "running"
		case "run.started":
			a.Status = "busy"
		case "run.completed", "run.failed", "run.aborted":
			a.Status = "running"
		}
	})
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		a.done = nil
		a.Status = "failed"
		a.record(core.Event{Type: "process.failed", Text: err.Error()})
		return err
	}
	now := time.Now()
	a.StartedAt = &now
	a.process = p
	a.PID = p.PID()
	go m.watch(a, p, done)
	return nil
}

func (m *Manager) watch(a *entry, p core.Process, done chan struct{}) {
	exited := make(chan error, 1)
	go func() { exited <- p.Wait() }()
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		if s, err := p.Sample(); err == nil {
			m.mu.Lock()
			if n := len(a.Samples); n == 0 || s.At.After(a.Samples[n-1].At) {
				a.Samples = appendRecent(a.Samples, s)
			}
			m.mu.Unlock()
		}
		select {
		case <-ticker.C:
		case err := <-exited:
			m.mu.Lock()
			a.process, a.done, a.StartedAt = nil, nil, nil
			a.PID = 0
			if a.Status == "stopping" {
				a.Status = "stopped"
				a.record(core.Event{Type: "process.stopped"})
			} else {
				a.Status = "failed"
				msg := "unexpected process exit"
				if err != nil {
					msg = err.Error()
				}
				a.record(core.Event{Type: "process.failed", Text: msg})
			}
			close(done)
			m.mu.Unlock()
			return
		}
	}
}

func (m *Manager) stop(a *entry) error {
	m.mu.Lock()
	p, done := a.process, a.done
	if p == nil {
		m.mu.Unlock()
		return nil
	}
	prev := a.Status
	a.Status = "stopping"
	m.mu.Unlock()
	if err := p.Stop(); err != nil {
		m.mu.Lock()
		defer m.mu.Unlock()
		if a.done == done {
			a.Status = prev
			a.record(core.Event{Type: "error", Text: err.Error()})
			return err
		}
		return nil
	}
	<-done
	return nil
}

func (m *Manager) Close() error {
	m.gate.Lock()
	defer m.gate.Unlock()
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	var wg sync.WaitGroup
	errs := make(chan error, len(m.agents))
	for _, a := range m.agents {
		wg.Go(func() {
			if err := m.stop(a); err != nil {
				errs <- err
			}
		})
	}
	wg.Wait()
	close(errs)
	var result error
	for err := range errs {
		result = errors.Join(result, err)
	}
	return result
}

func (a *entry) record(e core.Event) {
	if e.At.IsZero() {
		e.At = time.Now()
	}
	// Large model responses should never pin complete RPC frames in memory.
	const limit = 16 << 10
	if len(e.Text) > limit {
		n := limit
		for !utf8.RuneStart(e.Text[n]) {
			n--
		}
		e.Text = e.Text[:n] + "…"
	}
	a.Events = appendRecent(a.Events, e)
}

func appendRecent[T any](items []T, v T) []T {
	const maxRecent = 120
	if len(items) == maxRecent {
		copy(items, items[1:])
		items = items[:maxRecent-1]
	}
	return append(items, v)
}
