package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/luminyra/crew"
	"github.com/luminyra/fleet/internal/core"
)

type instruction struct {
	Op   string
	Text string
}

type report struct {
	ID       string
	Delivery int64
	PID      int
	Flush    bool
	Events   []core.Event
	Sample   *core.Sample
}

type remote struct {
	hub         *Hub
	id, node    string
	emit        func(core.Event)
	ready, done chan struct{}
	input       chan instruction
	err         error // published by closing done

	mu     sync.Mutex
	pid    int
	seen   time.Time
	sample core.Sample
}

func (p *remote) PID() int                 { p.mu.Lock(); defer p.mu.Unlock(); return p.pid }
func (p *remote) Prompt(text string) error { return p.send("prompt", text) }
func (p *remote) Abort() error             { return p.send("abort", "") }
func (p *remote) Wait() error              { <-p.done; return p.err }
func (p *remote) Sample() (core.Sample, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sample.At.IsZero() || time.Since(p.sample.At) > timeout {
		return core.Sample{}, errLost
	}
	return p.sample, nil
}

func (p *remote) send(op, text string) error {
	select {
	case p.input <- instruction{op, text}:
		return nil
	case <-p.done:
		return errLost
	case <-time.After(4 * time.Second):
		return errors.New("worker input timed out")
	}
}

func (p *remote) cancel() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, _ = p.hub.crew.Cancel(ctx, kind, p.id, "Fleet disconnected")
}

func (p *remote) Stop() error {
	if err := p.send("stop", ""); err != nil {
		p.cancel()
		return err
	}
	select {
	case <-p.done:
		return p.err
	case <-time.After(12 * time.Second):
		p.cancel()
		return errors.New("worker stop timed out")
	}
}

// A disconnected interactive session cannot be safely replayed. Wait for a
// confirmed clean exit before allowing an operator's restart to proceed.
func (p *remote) watch() {
	defer func() {
		p.hub.mu.Lock()
		delete(p.hub.active, p.id)
		p.hub.mu.Unlock()
		close(p.done)
	}()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		cmd, err := p.hub.crew.Get(ctx, kind, p.id)
		cancel()
		if err != nil || cmd.Finished() || cmd.State == crew.Unknown {
			if err != nil || cmd.State != crew.Succeeded {
				p.err = errLost
			}
			return
		}
		p.mu.Lock()
		stale := time.Since(p.seen) > 15*time.Second
		p.mu.Unlock()
		if stale {
			p.cancel()
			p.err = errLost
			return
		}
	}
}

func (h *Hub) exchange(w http.ResponseWriter, r *http.Request, node string) {
	var in report
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20)).Decode(&in) != nil || in.PID <= 0 {
		w.WriteHeader(400)
		return
	}
	h.mu.Lock()
	p := h.active[in.ID]
	h.mu.Unlock()
	if p == nil || p.node != node {
		w.WriteHeader(404)
		return
	}
	cmd, err := h.crew.Get(r.Context(), kind, p.id)
	if err != nil || cmd.State != crew.Running || cmd.Holder != node || cmd.Delivery != in.Delivery {
		w.WriteHeader(409)
		return
	}
	p.mu.Lock()
	if p.pid != 0 && p.pid != in.PID {
		p.mu.Unlock()
		w.WriteHeader(409)
		return
	}
	p.seen = time.Now()
	if in.Sample != nil {
		p.sample = *in.Sample
		p.sample.At = p.seen
	}
	if p.pid == 0 {
		p.pid = in.PID
		close(p.ready)
	}
	p.mu.Unlock()
	for _, e := range in.Events {
		e.AssignedNode = node
		p.emit(e)
	}
	var out instruction
	if !in.Flush {
		select {
		case <-p.done:
			w.WriteHeader(410)
			return
		case <-r.Context().Done():
			return
		case out = <-p.input:
		case <-time.After(400 * time.Millisecond):
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}
