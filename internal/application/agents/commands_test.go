package agents_test

import (
	"context"
	"errors"
	"testing"

	"github.com/luminyra/fleet/internal/application/agents"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/writ"
)

type fakeSupervisor struct {
	created []agent.Config
	actions []string
}

func (f *fakeSupervisor) List() []agent.Agent                      { return nil }
func (f *fakeSupervisor) Page(string, string, int, int) agent.Page { return agent.Page{} }
func (f *fakeSupervisor) Get(string) (agent.Agent, error)          { return agent.Agent{}, agent.ErrNotFound }
func (f *fakeSupervisor) Delete(context.Context, string) error     { return nil }
func (f *fakeSupervisor) Update(_ context.Context, id string, c agent.Config) (agent.Agent, error) {
	return agent.Agent{ID: id, Config: c, Status: agent.StatusStopped}, nil
}
func (f *fakeSupervisor) Create(_ context.Context, c agent.Config) (agent.Agent, error) {
	f.created = append(f.created, c)
	return agent.Agent{ID: "ABCDEFGHIJKLMNOPQRSTUVWXYZ", Config: c, Status: agent.StatusStopped}, nil
}
func (f *fakeSupervisor) Action(_ context.Context, _ string, action, _ string) error {
	f.actions = append(f.actions, action)
	return nil
}

func TestCommandsMiddlewareAndValidation(t *testing.T) {
	t.Parallel()
	sup := &fakeSupervisor{}
	var observed []string
	cmds := &agents.Commands{
		Supervisor: sup,
		Layers: []writ.Layer{
			writ.Middleware(func(ctx context.Context, call writ.Call, next func(context.Context) error) error {
				observed = append(observed, call.Operation)
				return next(ctx)
			}),
		},
	}

	if _, err := cmds.CreateAgent(t.Context(), agents.CreateAgentCmd{Config: agent.Config{Name: "   "}}); !errors.Is(err, agent.ErrInvalidInput) {
		t.Fatalf("expected validation error, got %v", err)
	}
	if len(sup.created) != 0 {
		t.Fatal("handler ran despite validation failure")
	}

	got, err := cmds.CreateAgent(t.Context(), agents.CreateAgentCmd{Config: agent.Config{Name: " review ", Model: "m", Workspace: "/w"}})
	if err != nil || got.Name != "review" {
		t.Fatalf("unexpected create result: %+v, %v", got, err)
	}

	if err := cmds.SubmitPrompt(t.Context(), agents.SubmitPromptCmd{ID: got.ID, Text: "  "}); !errors.Is(err, agent.ErrInvalidInput) {
		t.Fatalf("expected empty prompt rejection, got %v", err)
	}
	if err := cmds.StartAgent(t.Context(), agents.StartAgentCmd{ID: got.ID}); err != nil {
		t.Fatal(err)
	}
	if err := cmds.SubmitPrompt(t.Context(), agents.SubmitPromptCmd{ID: got.ID, Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	if err := cmds.AbortAgent(t.Context(), agents.AbortAgentCmd{ID: got.ID}); err != nil {
		t.Fatal(err)
	}
	if err := cmds.RestartAgent(t.Context(), agents.RestartAgentCmd{ID: got.ID}); err != nil {
		t.Fatal(err)
	}
	if err := cmds.StopAgent(t.Context(), agents.StopAgentCmd{ID: got.ID}); err != nil {
		t.Fatal(err)
	}
	if err := cmds.DeleteAgent(t.Context(), agents.DeleteAgentCmd{ID: got.ID}); err != nil {
		t.Fatal(err)
	}
	if len(observed) != 9 {
		t.Fatalf("expected 9 middleware observations, got %v", observed)
	}
}
