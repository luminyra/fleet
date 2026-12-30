//go:build integration

package cluster

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/fleet/internal/core"
)

// A running command must survive both the enqueue deadline and the first
// Crew lease renewal. The event on a spontaneous exit must not get lost.
func TestLeaseRenewal(t *testing.T) {
	t.Parallel()
	key := strings.Repeat("T", 32)
	h, err := New(map[string]string{"worker": key})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	srv := httptest.NewServer(h)
	defer srv.Close()
	ctx, cancel := context.WithCancel(t.Context())
	workerDone := make(chan error, 1)
	defer func() {
		cancel()
		if err := <-workerDone; err != nil {
			t.Error(err)
		}
	}()
	child := make(chan *fake, 1)
	go func() {
		workerDone <- Run(ctx, srv.URL, key, core.Node{Models: []string{"demo"}, Capacity: 1}, func(id string, c core.Config, emit func(core.Event)) (core.Process, error) {
			p := &fake{pid: 123, emit: emit, stopped: make(chan struct{})}
			child <- p
			return p, nil
		})
	}()
	for end := time.Now().Add(3 * time.Second); !h.Nodes()[0].Online; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("worker unavailable")
		}
	}
	events := make(chan core.Event, 10)
	p, err := h.Start("long", core.Config{Node: "auto", Model: "demo"}, func(e core.Event) { events <- e })
	if err != nil {
		t.Fatal(err)
	}
	<-events
	time.Sleep(18 * time.Second)
	if err := p.Prompt("still there"); err != nil {
		t.Fatal(err)
	}
	select {
	case e := <-events:
		if e.Text != "still there" {
			t.Fatal(e)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no response")
	}
	_ = (<-child).Stop()
	if p.Wait() == nil {
		t.Fatal("early exit reported as success")
	}
	select {
	case e := <-events:
		if e.Type != "sandbox.released" {
			t.Fatal(e)
		}
	default:
		t.Fatal("lost release event")
	}
}
