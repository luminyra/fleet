package cluster

import (
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/crew"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/tide"
)

func TestRemoteWatchCancel(t *testing.T) {
	t.Run("notification", func(t *testing.T) { testRemoteWatchCancel(t, false) })
	t.Run("missed notification", func(t *testing.T) { testRemoteWatchCancel(t, true) })
}

func testRemoteWatchCancel(t *testing.T, missed bool) {
	synctest.Test(t, func(t *testing.T) {
		h, err := New(map[string]string{"east": strings.Repeat("A", 32)})
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		_, err = h.crew.Open(t.Context(), "east", crew.Open{Info: []byte(`{"capacity":1,"models":["demo"]}`)})
		if err != nil {
			t.Fatal(err)
		}
		p, err := h.reserve("a", core.Config{Node: "east", Model: "demo"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if missed {
			h.watchers.Delete(p.id)
		}
		// Close also cancels while holding the hub lock.
		h.mu.Lock()
		p.cancel()
		h.mu.Unlock()
		if missed {
			time.Sleep(4 * time.Second)
		}
		synctest.Wait()
		select {
		case <-p.done:
			if !errors.Is(p.Wait(), errLost) {
				t.Fatal("cancellation reported as success")
			}
		default:
			t.Fatal("terminal transition was not detected in time")
		}
		if _, ok := h.watchers.Load(p.id); ok || h.Nodes()[0].Active != 0 {
			t.Fatal("watcher or capacity leaked")
		}
	})
}

func TestRemoteWatchTransitions(t *testing.T) {
	h := &Hub{}
	wake := make(chan struct{}, 1)
	h.watchers.Store("a", wake)
	tr := tide.Transition{ID: "a", Kind: "crew:" + kind, To: tide.State(crew.Running), Time: time.Now()}
	h.observe(t.Context(), tr)
	if len(wake) != 0 {
		t.Fatal("running transition triggered a redundant check")
	}
	tr.To = tide.State(crew.Unknown)
	h.observe(t.Context(), tr)
	if len(wake) != 1 {
		t.Fatal("missing uncertain outcome")
	}
	tr.To, tr.Finished = tide.State(crew.Failed), true
	h.observe(t.Context(), tr)
	if len(wake) != 1 {
		t.Fatal("terminal notifications were not coalesced")
	}
}
