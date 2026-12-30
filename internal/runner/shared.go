package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/hosted"
	"github.com/luminyra/fleet/internal/sandbox"
	"github.com/luminyra/keel"
)

// Shared multiplexes trusted, read-only agents. Credential brokers and
// Atoll leases remain in their own subprocesses.
func Shared(dir string, maxRuns int, isolated core.Start) core.Start {
	slots := make(chan struct{}, maxRuns)
	type provider struct {
		model  keel.Model
		redact *strings.Replacer
	}
	providers := make(map[string]provider)
	var mu sync.Mutex
	return func(id string, c core.Config, emit func(core.Event)) (core.Process, error) {
		if c.Template != "" || c.BerthMachineID != "" {
			if c.BerthMachineID != "" && os.Getenv("FLEET_BERTH_URL") == "" {
				return nil, errors.New("Berth unavailable")
			}
			return isolated(id, c, emit)
		}
		if !filepath.IsLocal(id) || filepath.Base(id) != id || id == "." {
			return nil, errors.New("invalid agent ID")
		}
		tools, err := hosted.Tools(context.Background(), c.Workspace)
		if err != nil {
			return nil, err
		}
		mu.Lock()
		v, ok := providers[c.Model]
		if !ok {
			v.model, err = sandbox.Resolve(c.Model)
			if err == nil {
				var pairs []string
				for _, k := range providerEnv(c.Model) {
					if s := os.Getenv(k); s != "" {
						pairs = append(pairs, s, "[redacted]")
					}
				}
				v.redact = strings.NewReplacer(pairs...)
				providers[c.Model] = v
			}
		}
		mu.Unlock()
		if err != nil {
			return nil, err
		}
		key := sessionKey(id, c, false)
		p := &sharedAgent{key: key, slots: slots, emit: emit, redact: v.redact, done: make(chan struct{}),
			agent: keel.Agent{Logger: slog.Default(), Model: v.model, Dir: c.Workspace, MaxTurns: 32, Tools: tools, Policy: hosted.Policy(),
				System: "Use only the read-only workspace and the available tools.",
				Store:  keel.NewFileStore(filepath.Join(dir, id, "shared"))}}
		emit(core.Event{At: time.Now(), Type: "ready", Session: key})
		return p, nil
	}
}

type sharedAgent struct {
	agent   keel.Agent
	key     string
	slots   chan struct{}
	emit    func(core.Event)
	redact  *strings.Replacer
	done    chan struct{}
	mu      sync.Mutex
	stopped bool
	cancel  context.CancelFunc
	runs    sync.WaitGroup
}

// The PID identifies the worker. Its RSS must not be charged to every agent.
func (p *sharedAgent) PID() int                     { return os.Getpid() }
func (p *sharedAgent) Sample() (core.Sample, error) { return core.Sample{}, errors.ErrUnsupported }
func (p *sharedAgent) Wait() error                  { <-p.done; p.runs.Wait(); return nil }
func (p *sharedAgent) Stop() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.stopped {
		p.stopped = true
		if p.cancel != nil {
			p.cancel()
		}
		close(p.done)
	}
	return nil
}
func (p *sharedAgent) Abort() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cancel != nil {
		p.cancel()
	}
	return nil
}

func (p *sharedAgent) Prompt(text string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped || p.cancel != nil {
		return errors.New("shared agent unavailable")
	}
	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel
	p.runs.Go(func() {
		defer cancel()
		end := p.isolate(func() core.Event { return p.execute(ctx, text) })
		p.mu.Lock()
		p.cancel = nil
		p.mu.Unlock()
		end.At = time.Now()
		p.emit(end)
	})
	return nil
}

// isolate fails the run if it panics here, since the process has many other
// agents. Keel does the same for the goroutine of its own loop.
func (p *sharedAgent) isolate(run func() core.Event) (end core.Event) {
	defer func() {
		if v := recover(); v != nil {
			slog.Error("Shared agent run panicked", "session", p.key, "panic", fmt.Sprint(v), "stack", string(debug.Stack()))
			end = core.Event{Type: "run.failed", Session: p.key, Text: "keel could not complete the run"}
		}
	}()
	return run()
}

// Acquire before loading history, and release the session after every run.
func (p *sharedAgent) execute(ctx context.Context, text string) core.Event {
	aborted := core.Event{Type: "run.aborted", Session: p.key}
	failed := core.Event{Type: "run.failed", Session: p.key, Text: "keel could not complete the run"}
	select {
	case <-ctx.Done():
		return aborted
	case p.slots <- struct{}{}:
	}
	defer func() { <-p.slots }()
	if ctx.Err() != nil {
		return aborted
	}
	s, err := p.agent.Open(ctx, p.key)
	if ctx.Err() != nil {
		return aborted
	}
	if err != nil {
		return failed
	}
	end := failed
	unsub := s.Subscribe(func(e keel.Event) {
		frame := sandbox.VisibleEvent(e)
		if frame == nil {
			return
		}
		data, err := json.Marshal(frame)
		if err != nil {
			return
		}
		event, err := decode(data)
		if err != nil || event.Type == "" {
			return
		}
		event.At = time.Now()
		event.Text = redactEvent(p.redact, event.Text)
		if e.Type == keel.EventRunCompleted {
			end = event
			return
		}
		p.emit(event)
	})
	defer unsub()
	run, err := s.Submit(ctx, keel.Input{Text: text})
	if err != nil {
		if ctx.Err() != nil {
			return aborted
		}
		return failed
	}
	stopAbort := context.AfterFunc(ctx, s.Abort)
	defer stopAbort()
	<-run.Done()
	return end
}
