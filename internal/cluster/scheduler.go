package cluster

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/luminyra/crew"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/tide"
)

const (
	leaseTTL      = 15 * time.Second
	sweepInterval = 2 * time.Second
	historyLimit  = 100
)

// Crew reports configured executors, including those that never connected,
// and the oldest page of outstanding Fleet commands.
func (h *Hub) Crew(ctx context.Context) (core.CrewSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	if !h.Healthy(ctx) {
		return core.CrewSnapshot{}, ErrUnavailable
	}
	out := core.CrewSnapshot{
		Enabled:   len(h.ids) > 0,
		Executors: make([]core.Executor, 0, len(h.ids)),
		Commands:  []core.Command{},
	}
	for _, id := range h.ids {
		ex, err := h.crew.Executor(ctx, id)
		if err != nil && !errors.Is(err, crew.ErrNotFound) {
			return core.CrewSnapshot{}, err
		}
		out.Executors = append(out.Executors, core.Executor{
			ID: id, Generation: ex.Generation, Online: ex.Online, Draining: ex.Draining, Seen: ex.Seen,
		})
	}
	page, err := h.crew.List(ctx, kind, crew.Query{
		States: []crew.State{crew.Queued, crew.Delivered, crew.Running, crew.Unknown},
		Limit:  200,
	})
	if err != nil {
		return core.CrewSnapshot{}, err
	}
	out.More = page.Next != ""
	for _, c := range page.Items {
		out.Commands = append(out.Commands, core.Command{
			ID: c.ID, State: string(c.State), Executor: c.Executor,
			Delivery: c.Delivery, Attempts: c.Attempts, Updated: c.Updated,
		})
	}
	return out, nil
}

// Tide invokes the observer after a commit, sometimes while reserve holds
// the Hub lock. Use an independent lock for this process-local history.
type history struct {
	mu   sync.Mutex
	rows []core.Transition
}

func (log *history) observe(_ context.Context, t tide.Transition) {
	log.mu.Lock()
	defer log.mu.Unlock()
	if len(log.rows) == historyLimit {
		log.rows = log.rows[1:]
	}
	log.rows = append(log.rows, core.Transition{
		ID: t.ID, Kind: t.Kind, Event: t.Event, From: string(t.From), To: string(t.To),
		Trigger: t.Trigger.String(), Version: t.Version, Time: t.Time,
	})
}

// Tide returns the most recently observed transitions first.
func (h *Hub) Tide() core.TideSnapshot {
	h.history.mu.Lock()
	rows := append([]core.Transition{}, h.history.rows...)
	h.history.mu.Unlock()
	slices.Reverse(rows)
	return core.TideSnapshot{
		Enabled: len(h.ids) > 0, LeaseSeconds: int(leaseTTL / time.Second),
		SweepSeconds: int(sweepInterval / time.Second), Transitions: rows,
	}
}
