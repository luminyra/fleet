package manager

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/fleet/internal/cluster"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/wake"
)

func batchManager(t *testing.T, n int, start core.Start) *Manager {
	t.Helper()
	m, err := New(t.TempDir(), start)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
	for i := range n {
		id := fmt.Sprintf("target-%05d", i)
		m.agents[id] = &entry{ID: id, Status: "stopped"}
	}
	return m
}

func submitAll(t *testing.T, m *Manager, n int) agent.Batch {
	t.Helper()
	p, err := m.PreviewBatch(t.Context(), agent.BatchSelection{Action: "start", All: true})
	if err != nil || p.Total != n {
		t.Fatal(p, err)
	}
	b, err := m.SubmitBatch(t.Context(), p.Token)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestBatchTenThousand(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	m := batchManager(t, 10000, func(string, core.Config, func(core.Event)) (core.Process, error) {
		calls.Add(1)
		return nil, agent.ErrNoWorker
	})
	b := submitAll(t, m, 10000)
	m.batches.wg.Wait()
	r, err := m.BatchDetails(b.ID, 9999, 10)
	if err != nil || r.Batch.Status != "completed" || calls.Load() != 10000 || r.Batch.Failed != 10000 || len(r.Failures) != 1 || r.Failures[0].Code != "no_worker" {
		t.Fatal(r, err, calls.Load())
	}
	m.agents["extra"] = &entry{ID: "extra", Status: "stopped"}
	if _, err := m.PreviewBatch(t.Context(), agent.BatchSelection{All: true, Action: "start"}); !errors.Is(err, agent.ErrInvalidInput) {
		t.Fatal(err)
	}
}

func TestCancelAndRetryBatch(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	entered := make(chan struct{}, batchParallel)
	var calls atomic.Int32
	m := batchManager(t, 120, func(string, core.Config, func(core.Event)) (core.Process, error) {
		if calls.Add(1) <= batchParallel {
			entered <- struct{}{}
			<-release
		}
		return nil, errors.New("private error")
	})
	defer unblock()
	ctx := t.Context()
	b := submitAll(t, m, 120)
	for range batchParallel {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("no dispatch")
		}
	}
	if m.Batches()[0].Running != batchParallel {
		t.Fatal(m.Batches())
	}
	for range batchDepth - 1 {
		other := submitAll(t, m, 120-batchParallel)
		if err := m.CancelBatch(ctx, other.ID); err != nil {
			t.Fatal(err)
		}
	}
	p, _ := m.PreviewBatch(ctx, agent.BatchSelection{Action: "start", All: true})
	if _, err := m.SubmitBatch(ctx, p.Token); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if err := m.CancelBatch(ctx, b.ID); err != nil {
		t.Fatal(err)
	}
	unblock()
	m.batches.wg.Wait()
	r, err := m.BatchDetails(b.ID, 0, 1)
	if err != nil || r.Batch.Status != "canceled" || r.Batch.Failed != batchParallel || calls.Load() != batchParallel || r.Failures[0].Code != "failed" {
		t.Fatal(r, err)
	}
	retry, err := m.PreviewBatch(ctx, agent.BatchSelection{RetryOf: b.ID})
	if err != nil || retry.Total != batchParallel {
		t.Fatal(retry, err)
	}
	again, err := m.SubmitBatch(ctx, retry.Token)
	if err != nil || again.RetryOf != b.ID {
		t.Fatal(again, err)
	}
	m.batches.wg.Wait()
	if calls.Load() != 2*batchParallel {
		t.Fatal(calls.Load())
	}
}

func TestFrozenBatch(t *testing.T) {
	t.Parallel()
	m := batchManager(t, 2, func(string, core.Config, func(core.Event)) (core.Process, error) { return nil, agent.ErrNoWorker })
	ctx := t.Context()
	s := agent.BatchSelection{All: true, Action: "start", Query: "TARGET-00001"}
	p, err := m.PreviewBatch(ctx, s)
	if err != nil || p.Total != 1 {
		t.Fatal(p, err)
	}
	other := wake.WithOrigin(ctx, wake.Origin{Actor: wake.SystemActor("other")})
	if _, err := m.SubmitBatch(other, p.Token); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	m.agents["target-00001"].generation++
	m.agents["target-00000"].Name = "target-00001"
	b, err := m.SubmitBatch(ctx, p.Token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.SubmitBatch(ctx, p.Token); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	m.batches.wg.Wait()
	r, err := m.BatchDetails(b.ID, 0, 20)
	if err != nil || len(r.Failures) != 1 || r.Failures[0].Code != "conflict" {
		t.Fatal(r, err)
	}
}

func TestControlRecovery(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ctx := t.Context()
	m, err := New(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	store := m.Controls()
	if err := store.SavePolicy(ctx, "east", agent.Admission{Limit: 7, Failures: 9, Starting: 3}); err != nil {
		t.Fatal(err)
	}
	openHub := func() *cluster.Hub {
		h, err := cluster.New(map[string]string{"east": strings.Repeat("X", 32)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { h.Close() })
		return h
	}
	h := openHub()
	if err := h.BindPolicies(ctx, store); err != nil {
		t.Fatal(err)
	}
	if err := h.SetAdmission("east", "pause", 0); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveBatch(ctx, agent.BatchRecord{Batch: agent.Batch{ID: "crash", Action: "start", Status: "running", Total: 10, Running: 2, Failed: 1}, Failures: []agent.BatchFailure{{AgentID: "a", Code: "no_worker"}}}); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if err := h.SetAdmission("east", "resume", 0); err == nil || !h.Nodes()[0].Admission.Paused {
		t.Fatal("published failed write")
	}
	recovered, err := New(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	h2 := openHub()
	if err := h2.BindPolicies(ctx, recovered.Controls()); err != nil {
		t.Fatal(err)
	}
	if got := *h2.Nodes()[0].Admission; got != (agent.Admission{Limit: 7, Paused: true, Persistent: true}) {
		t.Fatal(got)
	}
	r, err := recovered.BatchDetails("crash", 0, 10)
	if err != nil || r.Batch.Status != "interrupted" || r.Batch.Running != 0 || len(r.Failures) != 1 {
		t.Fatal(r, err)
	}
}
