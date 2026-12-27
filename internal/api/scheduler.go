package api

import (
	"context"
	"net/http"

	"github.com/luminyra/fleet/internal/core"
)

// Scheduler provides the two read-only views of a Fleet coordinator.
type Scheduler interface {
	Crew(context.Context) (core.CrewSnapshot, error)
	Tide() core.TideSnapshot
}

func (s *Server) crew(w http.ResponseWriter, r *http.Request) {
	if s.Scheduler == nil {
		reply(w, http.StatusOK, core.CrewSnapshot{Executors: []core.Executor{}, Commands: []core.Command{}})
		return
	}
	data, err := s.Scheduler.Crew(r.Context())
	if err != nil {
		fail(w, http.StatusServiceUnavailable, "crew snapshot unavailable")
		return
	}
	reply(w, http.StatusOK, data)
}

func (s *Server) tide(w http.ResponseWriter, _ *http.Request) {
	if s.Scheduler == nil {
		reply(w, http.StatusOK, core.TideSnapshot{Transitions: []core.Transition{}})
		return
	}
	reply(w, http.StatusOK, s.Scheduler.Tide())
}
