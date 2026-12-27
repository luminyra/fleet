package cluster

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/luminyra/crew"
)

func TestHub_Crew(t *testing.T) {
	t.Parallel()
	h, err := New(map[string]string{"east": strings.Repeat("A", 32), "west": strings.Repeat("B", 32)})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	ctx := t.Context()
	_, err = h.crew.Open(ctx, "east", crew.Open{Info: []byte(`{"private":"private-info"}`)})
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := h.crew.Enqueue(ctx, crew.Enqueue{
		Kind: kind, Executor: "east", Key: "private-key", Payload: "private-payload",
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := h.Crew(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Executors) != 2 || !got.Executors[0].Online || got.Executors[1].Generation != 0 {
		t.Fatalf("missing online or unconnected executor: %+v", got.Executors)
	}
	if len(got.Commands) != 1 || got.Commands[0].ID != cmd.ID || got.Commands[0].State != "queued" {
		t.Fatalf("queued command: %+v", got.Commands)
	}
	if _, err := h.crew.Cancel(
		ctx,
		kind,
		cmd.ID,
		"private-reason",
	); err != nil {
		t.Fatal(err)
	}
	after, err := h.Crew(ctx)
	if err != nil || len(after.Commands) != 0 {
		t.Fatalf("finished command still listed: %v %v", after.Commands, err)
	}
	transitions := h.Tide().Transitions
	if len(transitions) != 2 || transitions[0].To != "canceled" || transitions[1].To != "queued" {
		t.Fatalf("transitions out of order: %+v", transitions)
	}
	data, err := json.Marshal([]any{got, transitions})
	if err != nil || strings.Contains(string(data), "private") {
		t.Fatal("snapshot failed to marshal or exposed private data")
	}
}

func TestHub_Tide(t *testing.T) {
	t.Parallel()
	h, err := New(map[string]string{"east": strings.Repeat("A", 32)})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	for range historyLimit + 1 {
		if _, err := h.crew.Enqueue(t.Context(), crew.Enqueue{Kind: kind, Executor: "east"}); err != nil {
			t.Fatal(err)
		}
	}
	got := h.Tide()
	if len(got.Transitions) != historyLimit || got.Transitions[0].Kind != "crew:fleet.agent" {
		t.Fatal("unexpected history length or kind")
	}
	got.Transitions[0].ID = ""
	if h.Tide().Transitions[0].ID == "" {
		t.Fatal("snapshot aliases live history")
	}
}
