// Package api is the composition facade exposing Fleet's operator control-plane
// HTTP API over the 4-layer DDD + CQS architecture:
//   - internal/domain/agent      (pure domain models, validation, invariants, errors)
//   - internal/application/agents (typed writ.Command handlers + direct Queries)
//   - internal/adapter/runtime   (supervisor, scheduler, policy, tug adapters)
//   - internal/port/http         (inbound HTTP control-plane handlers)
package api

import (
	"context"
	"net/http"

	"github.com/luminyra/fleet/internal/adapter/runtime"
	"github.com/luminyra/fleet/internal/application/agents"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/fleet/internal/manager"
	porthttp "github.com/luminyra/fleet/internal/port/http"
	"github.com/luminyra/ward/authz"
	ward "github.com/luminyra/ward/sdk/go"
)

// ErrNoWorker reports that no online remote worker matches placement constraints.
var ErrNoWorker = agent.ErrNoWorker

// Scheduler provides the two read-only views of a Fleet coordinator.
type Scheduler = runtime.SchedulerSource

// Server configures and composes Fleet's operator HTTP control plane.
type Server struct {
	TugSnapshot    string
	Scheduler      Scheduler
	Manager        *manager.Manager
	Telemetry      http.Handler
	Storage        string
	Templates      []string
	Nodes          func() []core.Node
	SetAdmission   func(string, string, int) error
	ControlPlane   func() agent.ControlPlane
	WriteAvailable func() bool
	Root           string
	Models         []string
	Token          string
	Ward           *ward.Verifier
	Authz          *authz.Client
}

// Directory resolves existing directories before checking the operator's scope.
func Directory(path string) (string, error) {
	return runtime.Directory(path)
}

// Within reports whether path is lexically contained within root.
func Within(root, path string) bool {
	return agent.Within(root, path)
}

// Validate is also called at launch so a changed symlink or model allowlist
// cannot silently grant a persisted agent a different workspace or provider.
func (s *Server) Validate(c core.Config) error {
	return agents.ValidateConfigWithPolicy(runtime.ToDomainConfig(c), s.policy())
}

// Commands constructs the agent control-plane write commands bound to s.
func (s *Server) Commands() *agents.Commands {
	return &agents.Commands{
		SetAdmission: func(ctx context.Context, id, action string, limit int) error {
			if s.SetAdmission == nil {
				return agent.ErrNoWorker
			}
			err := s.SetAdmission(id, action, limit)
			s.Manager.RecordNodeAction(ctx, id, action, err)
			return err
		},
		Supervisor: s.supervisor(),
		Policy:     s.policy(),
	}
}

// Queries constructs the direct read-only agent control-plane queries bound to s.
func (s *Server) Queries() agents.Queries {
	var history agents.HistoryReader
	if s.Manager != nil {
		history = s.Manager
	}
	return agents.Queries{
		History:      history,
		Supervisor:   s.supervisor(),
		Policy:       s.policy(),
		Scheduler:    runtime.Scheduler{Source: func() runtime.SchedulerSource { return s.Scheduler }},
		TugSource:    runtime.TugReader{Path: func() string { return s.TugSnapshot }},
		ControlPlane: s.ControlPlane,
	}
}

// Handler returns the inbound HTTP handler for /api/* delegating to Commands and Queries.
func (s *Server) Handler() http.Handler {
	var batches agents.BatchQueue
	if s.Manager != nil {
		batches = s.Manager
	}
	return porthttp.AgentsHandler(s.Commands(), s.Queries(), porthttp.AdminOptions{
		Auth: func() porthttp.AdminAuth {
			return porthttp.AdminAuth{
				Token: s.Token,
				Ward:  s.Ward,
				Authz: s.Authz,
			}
		},
		Telemetry:      s.Telemetry,
		Batches:        batches,
		WriteAvailable: s.WriteAvailable,
	})
}

func (s *Server) supervisor() runtime.Supervisor {
	return runtime.Supervisor{Manager: func() *manager.Manager { return s.Manager }}
}

func (s *Server) policy() runtime.Policy {
	return runtime.Policy{
		GetStorage:   func() string { return s.Storage },
		GetRoot:      func() string { return s.Root },
		GetModels:    func() []string { return s.Models },
		GetTemplates: func() []string { return s.Templates },
		GetNodes:     func() func() []core.Node { return s.Nodes },
	}
}
