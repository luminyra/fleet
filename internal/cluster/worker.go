package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/crew"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/identity"
	"github.com/luminyra/resil"
	"github.com/luminyra/seal"
	"github.com/luminyra/trans"
)

// Run connects outbound only. The caller's start validates the worker's
// own workspace boundary before invoking the local or sandbox runner.
func Run(ctx context.Context, baseURL, token string, node core.Node, start core.Start) error {
	if !identity.Endpoint(baseURL) {
		return errors.New("Crew endpoint requires HTTPS or loopback HTTP")
	}
	if !validCapacity(node) || len(node.Models) == 0 || start == nil {
		return errors.New("invalid worker configuration")
	}
	source, err := identity.Worker(token)
	if err != nil {
		return err
	}
	transport := &seal.Transport{Source: source}
	if base, ok := http.DefaultTransport.(*http.Transport); ok && node.Shared {
		pool := base.Clone()
		pool.MaxIdleConnsPerHost = node.Capacity
		pool.MaxIdleConns = node.Capacity
		defer pool.CloseIdleConnections()
		transport.Base = pool
	}
	client := &http.Client{Transport: transport, Timeout: 6 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	idleClient := &http.Client{Transport: transport, Timeout: maxIdlePoll + 3*time.Second, CheckRedirect: client.CheckRedirect}
	w := crew.Worker{URL: strings.TrimSuffix(baseURL, "/"), Info: node, Client: client, Concurrency: node.Capacity,
		Header: make(http.Header), DrainTimeout: 14 * time.Second}
	var agents occupancy
	w.Handler = func(jobCtx context.Context, job *crew.Job) (any, error) {
		var l launch
		if job.Kind != kind || job.Decode(&l) != nil || !supports(node, l.ID, l.Config) {
			return nil, errors.New("unsupported agent")
		}
		lifetime, cancel := context.WithCancel(jobCtx)
		defer cancel()
		stop := context.AfterFunc(ctx, cancel)
		defer stop()
		leave, ok := agents.enter(lifetime, l.ID)
		if !ok {
			return nil, errLost
		}
		defer leave()
		return nil, serve(lifetime, &w, idleClient, job, l, start, node.Shared && l.Config.Template == "" && l.Config.BerthMachineID == "")
	}
	return w.Run(ctx)
}

// occupancy admits one job per agent. After an interruption the hub may send
// an agent back while its previous process is still stopping.
type occupancy struct {
	mu   sync.Mutex
	held map[string]chan struct{}
}

func (o *occupancy) enter(ctx context.Context, id string) (leave func(), ok bool) {
	for {
		o.mu.Lock()
		previous := o.held[id]
		if previous == nil {
			mine := make(chan struct{})
			if o.held == nil {
				o.held = make(map[string]chan struct{})
			}
			o.held[id] = mine
			o.mu.Unlock()
			return func() {
				o.mu.Lock()
				delete(o.held, id)
				o.mu.Unlock()
				close(mine)
			}, true
		}
		o.mu.Unlock()
		select {
		case <-previous:
		case <-ctx.Done():
			return nil, false
		}
	}
}

func serve(ctx context.Context, w *crew.Worker, idleClient *http.Client, job *crew.Job, l launch, start core.Start, shared bool) error {
	// Keep draining output until Wait returns, including sandbox cleanup on
	// both stop and unexpected exit. A hub that stays out of reach cancels and
	// stops the child instead of allowing a disconnected agent to keep running.
	buffer := 128
	if shared {
		buffer = 16
	}
	events := make(chan core.Event, buffer)
	drop, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	proc, err := start(l.ID, l.Config, func(e core.Event) {
		if len(e.Text) > 16<<10 {
			e.Text = e.Text[:16<<10] + "…"
		}
		select {
		case events <- e:
		case <-drop.Done():
		}
	})
	if err != nil {
		return errors.New("worker could not start agent")
	}
	exited := make(chan struct{})
	var exitErr error
	go func() { exitErr = proc.Wait(); close(exited) }()
	defer func() {
		cancel()
		select {
		case <-exited:
			return
		default:
		}
		_ = proc.Stop()
		<-exited
	}()
	var next time.Time
	stopping := false
	busy := false
	var seq int64
	heard := time.Now()
	for ctx.Err() == nil {
		in := report{ID: job.ID, Delivery: job.Delivery, PID: proc.PID()}
		select {
		case <-exited:
			in.Flush = true
		default:
		}
		if !in.Flush && !stopping && time.Now().After(next) {
			if sample, err := proc.Sample(); err == nil {
				in.Sample = &sample
			}
			next = time.Now().Add(2 * time.Second)
		}
		// Most shared runs wait for a slot. Park locally until output arrives,
		// staggering empty polls while staying within the four-second input deadline.
		if shared && (busy || stopping) && !in.Flush && len(events) == 0 {
			select {
			case event := <-events:
				in.Events = append(in.Events, event)
			case <-ctx.Done():
				return errLost
			case <-exited:
				in.Flush = true
			case <-time.After(time.Second + rand.N(time.Second)):
			}
		}
		for n := min(len(events), 16-len(in.Events)); n > 0; n-- {
			in.Events = append(in.Events, <-events)
		}
		for _, event := range in.Events {
			switch event.Type {
			case "run.completed", "run.failed", "run.aborted":
				busy = false
			}
		}
		in.Idle = shared && !busy && !stopping
		in.NoWait = shared && !in.Idle && len(in.Events) > 0
		client := w.Client
		if in.Idle && !in.Flush {
			in.LongPoll = true
			client = idleClient
		}
		var cmd instruction
		if l.Resend {
			seq++
			in.Seq = seq
			if in.Flush {
				heard = time.Now() // nothing is left to stop, only to report
			}
			cmd, err = persist(ctx, w, client, in, heard.Add(leaseTTL-stopMargin))
		} else {
			cmd, err = exchange(ctx, w, client, in)
		}
		if err != nil {
			return errLost
		}
		heard = time.Now()
		if in.Flush {
			if len(events) > 0 {
				continue
			}
			if stopping && exitErr == nil {
				return nil
			}
			return errLost
		}
		switch cmd.Op {
		case "prompt":
			busy = true
			err = proc.Prompt(cmd.Text)
		case "abort":
			err = proc.Abort()
		case "stop":
			if proc.Stop() != nil {
				return errLost
			}
			stopping = true
		}
		if err != nil {
			return errors.New("worker could not deliver input")
		}
	}
	return errLost
}

// An interactive prompt can fill a 64 KiB request. The hub's JSON encoder
// can expand one byte (e.g. '<') to a six-byte escape in the instruction.
const maxInstructionBytes = 512 << 10

// stopMargin is left of the lease to stop the process before the hub gives
// the agent up and may start it elsewhere.
const stopMargin = 3 * time.Second

var redelivery = resil.Retry{Delay: 100 * time.Millisecond, MaxDelay: 2 * time.Second, Jitter: 0.5}

// persist repeats a report until the hub answers it, says that the command
// is lost, or the deadline passes. Only a hub that recognizes a repeated
// report by its Seq may receive one twice.
func persist(ctx context.Context, w *crew.Worker, client *http.Client, in report, deadline time.Time) (instruction, error) {
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	// A dead connection must leave time to ask again on a new one.
	limit := maxIdlePoll + 1500*time.Millisecond
	for attempt := 1; ; attempt++ {
		try, stop := context.WithTimeout(ctx, limit)
		cmd, err := exchange(try, w, client, in)
		stop()
		if err == nil || errors.Is(err, errLost) || !redelivery.Wait(ctx, attempt) {
			return cmd, err
		}
		// A long poll may not fit in the rest of the lease.
		client, in.LongPoll, in.NoWait = w.Client, false, true
	}
}

// exchange returns errLost when the hub has given a definite answer that ends
// the command. Any other error leaves the outcome open.
func exchange(ctx context.Context, w *crew.Worker, client *http.Client, in report) (instruction, error) {
	b, err := json.Marshal(in)
	if err != nil {
		return instruction{}, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", w.URL+"/v1/exchange", bytes.NewReader(b))
	if err != nil {
		return instruction{}, err
	}
	req.Header = w.Header.Clone()
	req.Header.Set("Content-Type", "application/json")
	res, err := client.Do(req)
	if err != nil {
		return instruction{}, err
	}
	defer res.Body.Close()
	if in.LongPoll && res.StatusCode == http.StatusNoContent {
		return instruction{}, nil
	}
	switch res.StatusCode {
	case http.StatusOK:
	case http.StatusNoContent, http.StatusNotFound, http.StatusConflict, http.StatusGone:
		return instruction{}, errLost
	default:
		return instruction{}, fmt.Errorf("exchange returned status %d", res.StatusCode)
	}
	var cmd *instruction
	if err := (trans.JSONBody{MaxBytes: maxInstructionBytes}).Decode(res.Body, &cmd); err != nil {
		return instruction{}, err
	}
	if cmd == nil {
		return instruction{}, errLost
	}
	return *cmd, nil
}
