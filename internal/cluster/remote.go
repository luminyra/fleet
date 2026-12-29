package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/luminyra/crew"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/tide"
	"github.com/luminyra/trans"
)

type instruction struct {
	Op   string
	Text string
}

// Only workers with an extended exchange timeout opt in. Heartbeats and
// lease renewals use Crew's separate client and continue during a poll.
const maxIdlePoll = 8 * time.Second

type report struct {
	ID       string
	Delivery int64
	PID      int
	Flush    bool         `json:",omitempty"`
	Idle     bool         `json:",omitempty"`
	LongPoll bool         `json:",omitempty"`
	NoWait   bool         `json:",omitempty"`
	Events   []core.Event `json:",omitempty"`
	Sample   *core.Sample `json:",omitempty"`
}

type remote struct {
	hub         *Hub
	id, node    string
	emit        func(core.Event)
	ready, done chan struct{}
	input       chan instruction
	err         error // published by closing done

	mu       sync.Mutex
	pid      int
	seen     time.Time
	longPoll bool
	sample   core.Sample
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

// A commit can run while reserve or Close holds h.mu. Wake the watcher
// without blocking the observer or trusting the order of notifications.
func (h *Hub) observe(ctx context.Context, t tide.Transition) {
	h.history.observe(ctx, t)
	if t.Kind != "crew:"+kind || (!t.Finished && crew.State(t.To) != crew.Unknown) {
		return
	}
	if wake, ok := h.watchers.Load(t.ID); ok {
		select {
		case wake.(chan struct{}) <- struct{}{}:
		default:
		}
	}
}

// A disconnected interactive session cannot be safely replayed. Wait for a
// confirmed clean exit before allowing an operator's restart to proceed.
func (p *remote) watch() {
	wake := make(chan struct{}, 1)
	p.hub.watchers.Store(p.id, wake)
	defer func() {
		p.hub.watchers.Delete(p.id)
		p.hub.mu.Lock()
		delete(p.hub.active, p.id)
		p.hub.counts[p.node]--
		p.hub.mu.Unlock()
		close(p.done)
	}()
	// Check once after registration in case a fast failure preceded Store.
	// Each exchange already verifies the command. Only recheck on a
	// transition or a gap in those reports.
	const fallback = 4 * time.Second
	timer := time.NewTimer(fallback)
	defer timer.Stop()
	check := true
	for {
		if check {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			cmd, err := p.hub.crew.Get(ctx, kind, p.id)
			cancel()
			if err != nil || cmd.Finished() || cmd.State == crew.Unknown {
				if err != nil || cmd.State != crew.Succeeded {
					p.err = errLost
				}
				return
			}
		}
		p.mu.Lock()
		remaining := 15*time.Second - time.Since(p.seen)
		p.mu.Unlock()
		if remaining <= 0 {
			p.cancel()
			p.err = errLost
			return
		}
		timer.Reset(min(fallback, remaining))
		select {
		case <-wake:
			check = true
		case <-timer.C:
			p.mu.Lock()
			gap := time.Since(p.seen)
			check = gap >= fallback && (!p.longPoll || gap >= maxIdlePoll)
			p.mu.Unlock()
		}
	}
}

func (h *Hub) exchange(w http.ResponseWriter, r *http.Request, node string) {
	var in report
	if (trans.JSONBody{MaxBytes: 2 << 20}).Decode(r.Body, &in) != nil || in.PID <= 0 {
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
	p.longPoll = in.Idle && in.LongPoll && !in.Flush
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
	if !in.Flush && in.NoWait && len(in.Events) > 0 {
		// Shared workers wait for output locally. Deliver any pending input
		// now so the next event can be reported without a polling delay.
		select {
		case <-p.done:
			w.WriteHeader(410)
			return
		case out = <-p.input:
		default:
		}
	} else if !in.Flush {
		// Idle shared agents have no asynchronous output. Commands still wake
		// the poll immediately. Older workers have a six-second HTTP timeout.
		wait := 400 * time.Millisecond
		if in.Idle {
			wait = 3 * time.Second
			if in.LongPoll {
				// Spread reconnects after a burst of simultaneous completions.
				wait = maxIdlePoll - rand.N(time.Second)
			}
		}
		select {
		case <-p.done:
			w.WriteHeader(410)
			return
		case <-r.Context().Done():
			return
		case out = <-p.input:
		case <-time.After(wait):
			if in.Idle && in.LongPoll {
				w.Header().Set("Cache-Control", "no-store")
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}
