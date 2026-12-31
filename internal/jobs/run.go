package jobs

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/luminyra/fleet/internal/core"
)

// The local runner emits events serially and Wait drains its reader.
// Only keep the last visible answer and the final token counters.
type outcome struct {
	ready                        chan struct{}
	done                         chan struct{}
	requested, created, released bool
	answer, terminal             string
	input, output                int64
}

func (o *outcome) emit(e core.Event) {
	switch e.Type {
	case "sandbox.creating":
		o.requested = true
	case "sandbox.created":
		o.requested, o.created = true, true
	case "sandbox.released":
		o.released = true
	case "ready":
		if o.created {
			select {
			case o.ready <- struct{}{}:
			default:
			}
		}
	case "assistant.message":
		o.answer = ""
		if len(e.Text) <= 64<<10 {
			o.answer = e.Text
		}
	case "run.aborted", "run.failed", "run.completed":
		o.terminal = e.Type
		o.input, o.output = e.Input, e.Output
		select {
		case o.done <- struct{}{}:
		default:
		}
	}
}

func (s *Service) run(ctx context.Context, id string, g grant, prompt, user string) {
	o := outcome{ready: make(chan struct{}, 1), done: make(chan struct{}, 1)}
	state := "failed"
	if ctx.Err() == nil {
		cfg := grantConfig(g)
		cfg.User = user
		if p, err := s.start("job-"+id, cfg, o.emit); err == nil {
			state = s.execute(ctx, id, p, prompt, &o)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	defer delete(s.active, id)
	s.loads[g.Scope()]--
	rec, err := s.read(id)
	if err == nil {
		if rec.Job.Status == "cancel_requested" && state == "failed" && !o.requested {
			state = "cancelled"
		}
		if state == "succeeded" {
			rec.Job.Result = o.answer
		}
		rec.Job.Input, rec.Job.Output = o.input, o.output
		err = s.save(&rec, state)
	}
	if err != nil {
		slog.Error("cannot persist Fleet job outcome", "job", id)
	}
}

func (s *Service) markRunning(ctx context.Context, id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, err := s.read(id)
	return err == nil && ctx.Err() == nil && rec.Job.Status == "starting" && s.save(&rec, "running") == nil
}

func (s *Service) execute(ctx context.Context, id string, p core.Process, prompt string, o *outcome) string {
	exited := make(chan struct{})
	go func() { _ = p.Wait(); close(exited) }()
	sent := false
	select {
	case <-ctx.Done():
	case <-exited:
	case <-o.ready:
		if s.markRunning(ctx, id) && ctx.Err() == nil {
			sent = true
			if p.Prompt(prompt) == nil {
				select {
				case <-ctx.Done():
					// Give Keel time to confirm an abort before closing stdin.
					_ = p.Abort()
					select {
					case <-o.done:
					case <-exited:
					case <-time.After(3 * time.Second):
					}
				case <-o.done:
				case <-exited:
				}
			}
		}
	}
	err := p.Stop()
	<-exited
	if err != nil || (o.requested && !o.released) {
		return "unknown"
	}
	if !sent {
		if ctx.Err() != nil {
			return "cancelled"
		}
		return "failed"
	}
	switch o.terminal {
	case "run.completed":
		if strings.TrimSpace(o.answer) != "" {
			return "succeeded"
		}
		return "failed"
	case "run.aborted":
		return "cancelled"
	case "run.failed":
		return "failed"
	default:
		return "unknown"
	}
}
