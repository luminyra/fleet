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

	"github.com/luminyra/fleet/internal/adapter/persistence"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/wake"
)

const (
	batchSize     = 10000
	batchParallel = 16
	batchDepth    = 8
	batchFlush    = 64 // outcomes stored together; a crash repeats at most these

	// Workers reconnect after a coordinator restart. Until then a continued
	// start waits for one instead of failing.
	resumePatience = time.Minute
	resumeDelay    = 2 * time.Second
)

// Snapshots contain no prompts, workspace paths or model credentials.
// Generation changes on edits and launches, even after a failed start.
type batchTarget struct {
	id, status, node string
	generation       uint64
	config           string
	resumed          bool // confirmed under an earlier coordinator
}

func batchSnapshot(a *entry) batchTarget {
	return batchTarget{id: a.ID, status: a.Status, node: a.AssignedNode, generation: a.generation, config: toDomainConfig(a.Config).Fingerprint()}
}

// matches reports whether the agent is as the operator saw it. After a
// restart every process is gone, and only the definition can be compared.
func (t *batchTarget) matches(a *entry) bool {
	if t.resumed {
		return t.config == toDomainConfig(a.Config).Fingerprint()
	}
	return *t == batchSnapshot(a)
}

// reached reports whether a continued target is already as requested. The
// previous coordinator may have acted on it without recording the outcome.
func (t *batchTarget) reached(a *entry, action string) bool {
	if !t.resumed || a.command {
		return false
	}
	if action == agent.ActionStop {
		return a.process == nil && a.Desired != agent.DesiredRunning && !a.unsaved
	}
	return a.process != nil && a.Desired == agent.DesiredRunning
}

func eligible(a *entry, action string) bool {
	if a.command {
		return false
	}
	if action == agent.ActionStart {
		return a.process == nil && (a.Status == agent.StatusStopped || a.Status == agent.StatusFailed)
	}
	// Stopping an agent that is down keeps Fleet from starting it again.
	return a.process != nil && (a.Status == agent.StatusRunning || a.Status == agent.StatusBusy) ||
		a.process == nil && (a.Desired == agent.DesiredRunning || a.unsaved)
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
	mu       sync.Mutex // never held during I/O
	closed   bool
	stopping chan struct{} // closed with closed
	draining bool
	saving   int // batches being stored, which count towards batchDepth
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
	out := agent.BatchRecord{Batch: r.Batch, Failures: append([]agent.BatchFailure{}, window(r.Failures, offset, limit)...)}
	out.Skipped = slices.Clone(window(r.Skipped, offset, limit))
	return out, nil
}

func window[T any](items []T, offset, limit int) []T {
	first := min(offset, len(items))
	return items[first:min(first+limit, len(items))]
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
	actor := wake.OriginFrom(ctx).Actor
	q.mu.Lock()
	i := slices.IndexFunc(q.previews, func(p plan) bool {
		return p.Token == token && p.actor == actor && time.Now().Before(p.ExpiresAt)
	})
	if i < 0 || q.closed || len(q.pending)+q.saving >= batchDepth {
		q.mu.Unlock()
		return agent.Batch{}, ErrConflict
	}
	p := q.previews[i]
	q.previews = slices.Delete(q.previews, i, i+1)
	q.saving++
	q.mu.Unlock()
	now := time.Now().UTC()
	b := agent.Batch{ID: fmt.Sprintf("%016x-%s", now.UnixNano(), rand.Text()), Action: p.Action, AssignedNode: p.node, RetryOf: p.parent, CreatedAt: now, Status: "queued", Total: p.Total}
	r := agent.BatchRecord{Batch: b, Failures: []agent.BatchFailure{}}
	targets := make([]agent.BatchTarget, len(p.targets))
	for i, t := range p.targets {
		targets[i] = agent.BatchTarget{AgentID: t.id, Config: t.config}
	}
	err := m.controls.QueueBatch(ctx, r, targets)
	action := b.Action
	if p.parent != "" {
		action = "retry"
	}
	m.audit.RecordOperation(ctx, "batch", b.ID, action, err)
	q.mu.Lock()
	defer q.mu.Unlock()
	q.saving--
	if err != nil {
		q.previews = append(q.previews, p) // the operator can try again
		return agent.Batch{}, err
	}
	q.records = append([]agent.BatchRecord{r}, q.records[:min(len(q.records), agent.BatchHistory-1)]...)
	if q.closed {
		return b, nil // stored, so the next coordinator runs it
	}
	q.pending = append(q.pending, queuedBatch{b.ID, wake.WithOrigin(context.Background(), wake.OriginFrom(ctx)), p.targets})
	m.dispatchBatches()
	return b, nil
}

// dispatchBatches runs under the queue lock.
func (m *Manager) dispatchBatches() {
	q := &m.batches
	if !q.draining && !q.closed && len(q.pending) > 0 {
		q.draining = true
		q.wg.Go(m.drainBatches)
	}
}

// requeue prepares batches that an earlier coordinator did not finish, before
// the manager is used. Continuing them is safe: a repeated start finds the
// agent running or starts it, a repeated stop finds it stopped, and neither
// repeats a run. Agents whose definition has changed are refused.
func (m *Manager) requeue(unfinished []persistence.ResumableBatch) {
	q := &m.batches
	for _, u := range unfinished {
		job := queuedBatch{id: u.ID, ctx: wake.WithOrigin(context.Background(), wake.Origin{Actor: u.Actor})}
		stop := q.find(u.ID).Batch.Action == agent.ActionStop
		for _, t := range u.Targets {
			job.targets = append(job.targets, batchTarget{id: t.AgentID, config: t.Config, resumed: true})
			a := m.agents[t.AgentID]
			if stop && a != nil && a.Desired == agent.DesiredRunning && toDomainConfig(a.Config).Fingerprint() == t.Config {
				// Reconcile must not start what an operator wants stopped.
				a.Desired, a.unsaved = agent.DesiredStopped, true
			}
		}
		q.pending = append(q.pending, job)
	}
}

func (m *Manager) resumeBatches() {
	q := &m.batches
	q.mu.Lock()
	defer q.mu.Unlock()
	m.dispatchBatches()
}

func (m *Manager) CancelBatch(ctx context.Context, id string) (err error) {
	q := &m.batches
	q.mu.Lock()
	r := q.find(id)
	if r == nil {
		q.mu.Unlock()
		return ErrNotFound
	}
	if !r.Batch.Active() {
		q.mu.Unlock()
		return ErrConflict
	}
	r.Batch.Status = "canceling"
	q.mu.Unlock()
	if err := m.controls.StopBatch(ctx, id); err != nil {
		slog.Error("Fleet batch cancellation is not stored", "batch", id)
	}
	m.audit.RecordOperation(ctx, "batch", id, "cancel", nil)
	return nil
}

func (q *batchQueue) shutdown() {
	q.mu.Lock()
	if !q.closed {
		close(q.stopping)
	}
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
		if len(q.pending) == 0 || q.closed {
			q.draining = false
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
// I/O. Cancellation stops dispatch but drains already claimed work. A
// shutdown leaves the rest to the next coordinator.
func (m *Manager) runBatch(job queuedBatch) {
	q := &m.batches
	results := make(chan agent.BatchResult, batchParallel)
	patience := time.Now().Add(resumePatience)
	next := 0
	var unsaved []agent.BatchResult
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
				result := agent.BatchResult{AgentID: target.id}
				err := m.actionContext(job.ctx, target.id, action, "", &target)
				for target.resumed && errors.Is(err, agent.ErrNoWorker) && time.Now().Before(patience) && q.wait(job.id, resumeDelay) {
					err = m.actionContext(job.ctx, target.id, action, "", &target)
				}
				if err != nil {
					result.Code = failureCode(err)
				}
				results <- result
			}()
		}
		running, interrupted, status := b.Running, q.closed && b.Status == "running" && next < len(job.targets), b.Status
		q.mu.Unlock()
		if running == 0 {
			if interrupted {
				if err := m.controls.SaveResults(job.ctx, job.id, unsaved); err != nil {
					slog.Error("Fleet batch progress is not stored", "batch", job.id)
				}
				return
			}
			m.finishBatch(job, next, status, unsaved)
			return
		}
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
		q.mu.Unlock()
		unsaved = append(unsaved, result)
		if len(unsaved)%batchFlush == 0 {
			if err := m.controls.SaveResults(job.ctx, job.id, unsaved); err != nil {
				slog.Error("Fleet batch checkpoint failed", "batch", job.id)
			} else {
				unsaved = nil
			}
		}
	}
}

func (m *Manager) finishBatch(job queuedBatch, next int, status string, unsaved []agent.BatchResult) {
	q := &m.batches
	q.mu.Lock()
	record := *q.find(job.id)
	q.mu.Unlock()
	record.Batch.Status = "completed"
	if status == "canceling" {
		record.Batch.Status = "canceled"
	}
	for _, t := range job.targets[next:] {
		record.Skipped = append(record.Skipped, t.id)
	}
	if err := m.controls.FinishBatch(job.ctx, record, unsaved); err != nil {
		slog.Error("Fleet batch result persistence failed", "batch", job.id)
		record.Batch.Status = "storage_error"
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	*q.find(job.id) = record
}

// wait pauses a continued target, and reports whether its batch still runs.
func (q *batchQueue) wait(id string, d time.Duration) bool {
	select {
	case <-q.stopping:
		return false
	case <-time.After(d):
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.find(id).Batch.Status == "running"
}
