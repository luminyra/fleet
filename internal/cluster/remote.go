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
	// Seq numbers the reports of one delivery from 1. A report that is sent
	// again keeps its number, so that its events apply once and it gets the
	// instruction that the lost answer carried. Older workers send none and
	// never repeat a report.
	Seq      int64        `json:",omitempty"`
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

	// turn is held by the one exchange that applies events and takes input.
	// It guards seq and reply.
	turn  chan struct{}
	seq   int64
	reply *instruction // answer to seq, in case the worker asks again

	mu       sync.Mutex
	yield    chan struct{} // closed when another exchange wants the turn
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

// take waits for the turn. The worker sends one report at a time, so an
// exchange that still waits for input when the next one arrives has lost its
// connection and must leave the input to its successor.
func (p *remote) take(ctx context.Context) (yield <-chan struct{}, ok bool) {
	mine := make(chan struct{})
	p.mu.Lock()
	if p.yield != nil {
		close(p.yield)
	}
	p.yield = mine
	p.mu.Unlock()
	select {
	case p.turn <- struct{}{}:
		return mine, true
	case <-mine:
	case <-ctx.Done():
	}
	return nil, false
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
		next := fallback
		var unread, expired bool
		if check {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			cmd, err := p.hub.crew.Get(ctx, kind, p.id)
			cancel()
			switch {
			case err == nil && !cmd.Finished() && cmd.State != crew.Unknown:
			case err == nil && cmd.State == crew.Succeeded:
				return
			case err == nil && cmd.State == crew.Unknown:
				// The lease ran out without a word from the worker, which
				// stops the process by itself within leaseTTL of its last
				// report. Only then may the agent start elsewhere.
				expired = true
			case err == nil, errors.Is(err, crew.ErrNotFound):
				p.err = errLost
				return
			default:
				// A failed read says nothing about the lease. Ask again
				// until the worker has been silent for too long.
				unread, next = true, time.Second
			}
		}
		p.mu.Lock()
		remaining := leaseTTL - time.Since(p.seen)
		p.mu.Unlock()
		if remaining <= 0 {
			if !expired { // keep an unknown outcome for inspection
				p.cancel()
			}
			p.err = errLost
			return
		}
		timer.Reset(min(next, remaining))
		select {
		case <-p.hub.down:
			p.err = errLost
			return
		case <-wake:
			check = true
		case <-timer.C:
			p.mu.Lock()
			gap := time.Since(p.seen)
			check = unread || expired || gap >= fallback && (!p.longPoll || gap >= maxIdlePoll)
			p.mu.Unlock()
		}
	}
}

// lookup returns the process of a command that this hub started on node. A
// worker can report on a command before reserve has learned its ID, so an
// unknown one waits for the launches in flight to that node.
func (h *Hub) lookup(ctx context.Context, id, node string) *remote {
	h.mu.Lock()
	p := h.active[id]
	var launching []chan struct{}
	if p == nil {
		for settled, target := range h.launching {
			if target == node {
				launching = append(launching, settled)
			}
		}
	}
	h.mu.Unlock()
	for _, settled := range launching {
		select {
		case <-settled:
		case <-ctx.Done():
			return nil
		}
		h.mu.Lock()
		p = h.active[id]
		h.mu.Unlock()
		if p != nil {
			break
		}
	}
	if p == nil || p.node != node {
		return nil
	}
	return p
}

// exchange answers 404, 409 or 410 only when the worker has lost the command
// and must stop its process. 503 means that the hub cannot tell now: the
// worker keeps the process and repeats the report within its lease.
func (h *Hub) exchange(w http.ResponseWriter, r *http.Request, node string) {
	var in report
	if (trans.JSONBody{MaxBytes: 2 << 20}).Decode(r.Body, &in) != nil || in.PID <= 0 || in.Seq < 0 {
		w.WriteHeader(400)
		return
	}
	p := h.lookup(r.Context(), in.ID, node)
	if p == nil {
		w.WriteHeader(404)
		return
	}
	cmd, err := h.crew.Get(r.Context(), kind, p.id)
	if err != nil && !errors.Is(err, crew.ErrNotFound) {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if err != nil || cmd.State != crew.Running || cmd.Holder != node || cmd.Delivery != in.Delivery {
		w.WriteHeader(409)
		return
	}
	yield, ok := p.take(r.Context())
	if !ok {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	status, out := p.serve(r.Context(), in, node, yield)
	// Free the turn first: writing to a lost connection can block.
	<-p.turn
	w.Header().Set("Cache-Control", "no-store")
	if status != http.StatusOK {
		w.WriteHeader(status)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

// serve applies one report and waits for input. The caller holds the turn.
func (p *remote) serve(ctx context.Context, in report, node string, yield <-chan struct{}) (int, instruction) {
	var out instruction
	if in.Seq < p.seq {
		return http.StatusConflict, out // a delayed copy of an answered report
	}
	p.mu.Lock()
	if p.pid != 0 && p.pid != in.PID {
		p.mu.Unlock()
		return http.StatusConflict, out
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
	if in.Seq == 0 || in.Seq > p.seq {
		for _, e := range in.Events {
			e.AssignedNode = node
			p.emit(e)
		}
		p.seq, p.reply = in.Seq, nil
	} else if p.reply != nil {
		return http.StatusOK, *p.reply
	}
	if in.Flush {
		return http.StatusOK, out
	}
	taken := func(v instruction) (int, instruction) {
		if in.Seq > 0 {
			p.reply = &v
		}
		return http.StatusOK, v
	}
	if in.NoWait && (len(in.Events) > 0 || in.Seq > 0) {
		// Shared workers wait for output locally. Deliver any pending input
		// now so the next event can be reported without a polling delay.
		select {
		case <-p.done:
			return http.StatusGone, out
		case v := <-p.input:
			return taken(v)
		default:
			return http.StatusOK, out
		}
	}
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
	var input *instruction
	select {
	case <-p.done:
		return http.StatusGone, out
	case <-ctx.Done():
		return http.StatusServiceUnavailable, out
	case <-yield:
		return http.StatusServiceUnavailable, out
	case v := <-p.input:
		input = &v
	case <-time.After(wait):
	}
	// The worker counts its lease from this answer.
	p.mu.Lock()
	p.seen = time.Now()
	p.mu.Unlock()
	if input != nil {
		return taken(*input)
	}
	if in.Idle && in.LongPoll {
		return http.StatusNoContent, out
	}
	return http.StatusOK, out
}
