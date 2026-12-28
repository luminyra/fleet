package agent_test

import (
	"errors"
	"testing"
	"time"

	"github.com/luminyra/fleet/internal/domain/agent"
)

func TestIsRefusal(t *testing.T) {
	t.Parallel()
	for _, err := range []error{
		agent.ErrNotFound,
		agent.ErrConflict,
		agent.ErrMachineAssigned,
		agent.ErrUnknownAction,
		agent.ErrInvalidInput,
		agent.ValidationError{Msg: "invalid name"},
	} {
		if !agent.IsRefusal(err) {
			t.Errorf("expected refusal for %v", err)
		}
	}
	for _, err := range []error{
		agent.ErrCatalogUnavailable,
		agent.ErrNoWorker,
		agent.ErrCrewUnavailable,
		agent.ErrTugUnavailable,
		errors.New("db down"),
	} {
		if agent.IsRefusal(err) {
			t.Errorf("expected non-refusal for %v", err)
		}
	}
}

func TestConfigAndCatalogInvariants(t *testing.T) {
	t.Parallel()
	const validMachine = "machine_0190a1b2-0000-7000-8000-0000000000a1"
	const idA = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	const idB = "ABCDEFGHIJKLMNOPQRSTUVWXYZ2"

	defs := agent.Definitions{
		idA: {Name: "a", BerthMachineID: validMachine},
		idB: {Name: "b", BerthMachineID: validMachine},
	}
	if !errors.Is(defs.Validate(), agent.ErrMachineAssigned) {
		t.Fatalf("expected ErrMachineAssigned, got %v", defs.Validate())
	}
	if !agent.ActionRequiresHealthyCatalog(agent.ActionStart) ||
		!agent.ActionRequiresHealthyCatalog(agent.ActionRestart) ||
		!agent.ActionRequiresHealthyCatalog(agent.ActionPrompt) {
		t.Fatal("start/restart/prompt must require healthy catalog")
	}
	if agent.ActionRequiresHealthyCatalog(agent.ActionStop) || agent.ActionRequiresHealthyCatalog(agent.ActionAbort) {
		t.Fatal("stop/abort must stay available during DB outage")
	}
	if !agent.CanMutateConfig(false, false, false) || agent.CanMutateConfig(false, true, false) || agent.CanMutateConfig(false, false, true) || agent.CanMutateConfig(true, false, false) {
		t.Fatal("unexpected CanMutateConfig result")
	}
	if !agent.CanPerformAction(agent.ActionPrompt, agent.StatusRunning, true) || agent.CanPerformAction(agent.ActionPrompt, agent.StatusBusy, true) {
		t.Fatal("unexpected CanPerformAction result")
	}
	if err := (agent.PageRequest{Limit: 20, Offset: 0, Status: agent.StatusRunning}).Validate(); err != nil {
		t.Fatal(err)
	}
	if err := (agent.PageRequest{Limit: 0}).Validate(); !errors.Is(err, agent.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput, got %v", err)
	}
	snap := agent.TugSnapshot{
		ObservedAt: time.Now(),
		Services:   []agent.TugService{{Name: "bell", PID: 1, Address: "https://example.com", After: []string{"ward"}}},
	}
	if !snap.Valid() {
		t.Fatal("expected valid tug snapshot")
	}
}
