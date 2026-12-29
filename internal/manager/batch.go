package manager

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/wake"
)

const (
	batchSize     = 10000
	batchParallel = 16
	batchDepth    = 8
)

// Snapshots contain no prompts, workspace paths or model credentials.
// Generation changes on edits and launches, even after a failed start.
type batchTarget struct {
	id, status, node string
	generation       uint64
}

func batchSnapshot(a *entry) batchTarget {
	return batchTarget{a.ID, a.Status, a.AssignedNode, a.generation}
}
func eligible(a *entry, action string) bool {
	if a.command {
		return false
	}
	if action == agent.ActionStart {
		return a.process == nil && (a.Status == agent.StatusStopped || a.Status == agent.StatusFailed)
	}
	return a.process != nil && (a.Status == agent.StatusRunning || a.Status == agent.StatusBusy)
}

type plan struct {
	agent.BatchPreview
	actor        wake.Actor
	node, parent string
	targets      []batchTarget
}
type queuedBatch struct {
	id      string
	ctx     context.Context
	targets []batchTarget
}
type batchQueue struct {
	mu       sync.Mutex
	closed   bool
	wg       sync.WaitGroup
	previews []plan
	pending  []queuedBatch
	records  []agent.BatchRecord
}

func (q *batchQueue) find(id string) *agent.BatchRecord {
	for i := range q.records {
		if q.records[i].Batch.ID == id {
			return &q.records[i]
		}
	}
	return nil
}

func (m *Manager) Batches() []agent.Batch {
	q := &m.batches
	q.mu.Lock()
	defer q.mu.Unlock()
	items := make([]agent.Batch, len(q.records))
	for i, r := range q.records {
		items[i] = r.Batch
	}
	return items
}

func (m *Manager) BatchDetails(id string, offset, limit int) (agent.BatchRecord, error) {
	q := &m.batches
	q.mu.Lock()
	defer q.mu.Unlock()
	if offset < 0 || limit < 1 || limit > 100 {
		return agent.BatchRecord{}, agent.ValidationError{Msg: "invalid failure page"}
	}
	r := q.find(id)
	if r == nil {
		return agent.BatchRecord{}, ErrNotFound
	}
	first := min(offset, len(r.Failures))
	end := min(first+limit, len(r.Failures))
	return agent.BatchRecord{Batch: r.Batch, Failures: append([]agent.BatchFailure{}, r.Failures[first:end]...)}, nil
}

func (m *Manager) retrySelection(id string) (agent.BatchSelection, error) {
	q := &m.batches
	q.mu.Lock()
	defer q.mu.Unlock()
	r := q.find(id)
	if r == nil {
		return agent.BatchSelection{}, ErrNotFound
	}
	if r.Batch.Active() || len(r.Failures) == 0 {
		return agent.BatchSelection{}, ErrConflict
	}
	s := agent.BatchSelection{Action: r.Batch.Action, AssignedNode: r.Batch.AssignedNode, RetryOf: id}
	for _, f := range r.Failures {
		s.IDs = append(s.IDs, f.AgentID)
	}
	return s, nil
}

func (m *Manager) PreviewBatch(ctx context.Context, s agent.BatchSelection) (agent.BatchPreview, error) {
	var empty agent.BatchPreview
	if s.RetryOf != "" {
		if s.Action != "" || s.All || s.IDs != nil || s.Status != "" || s.Query != "" || s.AssignedNode != "" {
			return empty, agent.ValidationError{Msg: "retry requires only retryOf"}
		}
		var err error
		s, err = m.retrySelection(s.RetryOf)
		if err != nil {
			return empty, err
		}
	} else if s.All == (s.IDs != nil) || s.IDs != nil && (len(s.IDs) == 0 || len(s.IDs) > 100) {
		return empty, agent.ValidationError{Msg: "choose all matches or 1 to 100 ids"}
	}
	if s.Action != agent.ActionStart && s.Action != agent.ActionStop || s.Status != "" && !agent.ValidStatus(s.Status) || s.AssignedNode != "" && s.Action != agent.ActionStop {
		return empty, agent.ValidationError{Msg: "invalid batch operation or filter"}
	}
	p := plan{actor: wake.OriginFrom(ctx).Actor, node: s.AssignedNode, parent: s.RetryOf,
		Action: s.Action}
	query := strings.ToLower(strings.TrimSpace(s.Query))
	ids := make(map[string]bool, len(s.IDs))
	for _, id := range s.IDs {
		ids[id] = true
	}
	m.mu.Lock()
	for _, a := range m.agents {
		if (s.All || ids[a.ID]) && eligible(a, s.Action) && inScope(&a.Agent, s.AssignedNode, s.Status, query) {
			p.targets = append(p.targets, batchSnapshot(a))
			if len(p.targets) > batchSize {
				break
			}
		}
	}
	m.mu.Unlock()
	if len(p.targets) > batchSize {
		return empty, agent.ValidationError{Msg: "batch exceeds 10000 agents; narrow the filter"}
	}
	if len(p.targets) == 0 {
		return p.BatchPreview, nil
	}
	slices.SortFunc(p.targets, func(a, b batchTarget) int { return cmp.Compare(a.id, b.id) })
	p.Total = len(p.targets)
	p.Token = rand.Text()
	p.ExpiresAt = time.Now().UTC().Add(time.Minute)
	q := &m.batches
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return empty, ErrConflict
	}
	if len(q.previews) >= 16 {
		q.previews = slices.Delete(q.previews, 0, 1)
	}
	q.previews = append(q.previews, p)
	return p.BatchPreview, nil
}

func (m *Manager) SubmitBatch(ctx context.Context, token string) (agent.Batch, error) {
	q := &m.batches
	q.mu.Lock()
	defer q.mu.Unlock()
	i := slices.IndexFunc(q.previews, func(p plan) bool {
		return p.Token == token && p.actor == wake.OriginFrom(ctx).Actor && time.Now().Before(p.ExpiresAt)
	})
	if i < 0 || q.closed || len(q.pending) >= batchDepth {
		return agent.Batch{}, ErrConflict
	}
	p := q.previews[i]
	now := time.Now().UTC()
	b := agent.Batch{ID: fmt.Sprintf("%016x-%s", now.UnixNano(), rand.Text()), Action: p.Action, AssignedNode: p.node, RetryOf: p.parent, CreatedAt: now, Status: "queued", Total: p.Total}
	r := agent.BatchRecord{Batch: b, Failures: []agent.BatchFailure{}}
	err := m.controls.SaveBatch(ctx, r)
	action := b.Action
	if p.parent != "" {
		action = "retry"
	}
	m.audit.RecordOperation(ctx, "batch", b.ID, action, err)
	if err != nil {
		return agent.Batch{}, err
	}
	q.previews = slices.Delete(q.previews, i, i+1)
	q.records = append([]agent.BatchRecord{r}, q.records[:min(len(q.records), agent.BatchHistory-1)]...)
	q.pending = append(q.pending, queuedBatch{b.ID, wake.WithOrigin(context.Background(), wake.OriginFrom(ctx)), p.targets})
	if len(q.pending) == 1 {
		q.wg.Go(m.drainBatches)
	}
	return b, nil
}

func (m *Manager) CancelBatch(ctx context.Context, id string) (err error) {
	q := &m.batches
	q.mu.Lock()
	defer q.mu.Unlock()
	r := q.find(id)
	if r == nil {
		return ErrNotFound
	}
	if !r.Batch.Active() {
		return ErrConflict
	}
	r.Batch.Status = "canceling"
	m.audit.RecordOperation(ctx, "batch", id, "cancel", nil)
	return nil
}

func (q *batchQueue) shutdown() {
	q.mu.Lock()
	q.closed = true
	q.previews = nil
	q.mu.Unlock()
	q.wg.Wait()
}

func (m *Manager) drainBatches() {
	q := &m.batches
	for {
		q.mu.Lock()
		job := q.pending[0]
		q.mu.Unlock()
		m.runBatch(job)
		q.mu.Lock()
		q.pending = slices.Delete(q.pending, 0, 1)
		if len(q.pending) == 0 {
			q.mu.Unlock()
			return
		}
		q.mu.Unlock()
	}
}

func failureCode(err error) string {
	switch {
	case errors.Is(err, agent.ErrNoWorker):
		return "no_worker"
	case errors.Is(err, ErrConflict):
		return "conflict"
	case errors.Is(err, ErrNotFound):
		return "not_found"
	case errors.Is(err, ErrCatalogUnavailable):
		return "unavailable"
	default:
		return "failed"
	}
}

// Only one dispatcher runs. Never hold the queue or catalog lock across
// process I/O. Cancellation stops dispatch but drains already claimed work.
func (m *Manager) runBatch(job queuedBatch) {
	q := &m.batches
	results := make(chan agent.BatchFailure, batchParallel)
	next := 0
	for {
		q.mu.Lock()
		r := q.find(job.id)
		b := &r.Batch
		if b.Status == "queued" {
			b.Status = "running"
		}
		for !q.closed && b.Status == "running" && b.Running < batchParallel && next < len(job.targets) {
			target := job.targets[next]
			next++
			b.Running++
			action := b.Action
			go func() {
				result := agent.BatchFailure{AgentID: target.id}
				if err := m.actionContext(job.ctx, target.id, action, "", &target); err != nil {
					result.Code = failureCode(err)
				}
				results <- result
			}()
		}
		if b.Running == 0 {
			switch {
			case q.closed:
				b.Status = "interrupted"
			case b.Status == "canceling":
				b.Status = "canceled"
			default:
				b.Status = "completed"
			}
			if err := m.controls.SaveBatch(job.ctx, *r); err != nil {
				slog.Error("Fleet batch result persistence failed", "batch", job.id)
				b.Status = "storage_error"
			}
			q.mu.Unlock()
			return
		}
		q.mu.Unlock()
		result := <-results
		q.mu.Lock()
		r = q.find(job.id)
		r.Batch.Running--
		if result.Code == "" {
			r.Batch.Succeeded++
		} else {
			r.Batch.Failed++
			r.Failures = append(r.Failures, result)
		}
		checkpoint := *r
		q.mu.Unlock()
		if (checkpoint.Batch.Succeeded+checkpoint.Batch.Failed)%256 == 0 {
			if err := m.controls.SaveBatch(job.ctx, checkpoint); err != nil {
				slog.Error("Fleet batch checkpoint failed", "batch", job.id)
			}
		}
	}
}
