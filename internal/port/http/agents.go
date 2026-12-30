// Package http implements Fleet's inbound HTTP control-plane adapters for the
// operator agent API (/api/*) and private one-shot sandbox job API (/v1/jobs*).
package http

import (
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/luminyra/codec/json"
	"github.com/luminyra/fleet/internal/application/agents"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/seal"
	"github.com/luminyra/sl"
	"github.com/luminyra/trans"
	"github.com/luminyra/wake"
	"github.com/luminyra/ward/authz"
	ward "github.com/luminyra/ward/sdk/go"
	"go.opentelemetry.io/otel/trace"
)

// AdminAuth supplies the active administrator authentication settings.
type AdminAuth struct {
	Token string
	Ward  *ward.Verifier
	Authz *authz.Client
}

// AdminOptions configures transport-level authentication and optional telemetry
// exposition for the operator HTTP API.
type AdminOptions struct {
	Batches   agents.BatchQueue
	Auth      func() AdminAuth
	Telemetry http.Handler
	// WriteAvailable is checked after authentication and before every mutating
	// API call, except those that only stop work this process still holds.
	WriteAvailable func() bool
}

// AgentsHandler builds the inbound HTTP handler for Fleet's /api/* control plane.
func AgentsHandler(cmds *agents.Commands, queries agents.Queries, opts AdminOptions) http.Handler {
	h := &agentsHTTP{
		cmds:    cmds,
		queries: queries,
		opts:    opts,
	}
	return h.handler()
}

type agentsHTTP struct {
	cmds    *agents.Commands
	queries agents.Queries
	opts    AdminOptions
}

func (h *agentsHTTP) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/crew", h.crew)
	mux.HandleFunc("GET /api/tide", h.tide)
	if h.queries.TugEnabled() {
		mux.HandleFunc("GET /api/tug", h.tug)
	}
	mux.HandleFunc("GET /api/info", h.info)
	if h.opts.Batches != nil {
		h.registerBatches(mux)
	}
	mux.HandleFunc("POST /api/nodes/{node}/{action}", h.admission)
	mux.HandleFunc("GET /api/agents", h.listAgents)
	mux.HandleFunc("GET /api/tasks", h.tasks)
	mux.HandleFunc("GET /api/audit", h.auditHistory)
	mux.HandleFunc("GET /api/metrics", h.metrics)
	if h.opts.Telemetry != nil {
		mux.Handle("GET /api/telemetry", h.opts.Telemetry)
	}
	for _, pattern := range []string{
		"GET /api/agents/{id}",
		"POST /api/agents",
		"PUT /api/agents/{id}",
		"DELETE /api/agents/{id}",
		"POST /api/agents/{id}/{action}",
	} {
		mux.HandleFunc(pattern, h.agent)
	}
	// Only write operations are audited. Exclude the entire query because
	// values may be sensitive.
	audit := sl.HTTPMiddleware(slog.Default(), sl.HTTPConfig{})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		actor := wake.OriginFrom(r.Context()).Actor
		sl.AddRequestAttrs(r.Context(), slog.String("actor", actor.ID), slog.String("actor_kind", string(actor.Kind)))
		mux.ServeHTTP(w, r)
		sl.AddRequestAttrs(r.Context(), slog.String("agent", r.PathValue("id")), slog.String("node", r.PathValue("node")), slog.String("action", r.PathValue("action")))
	}))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || token == "" {
			fail(w, http.StatusUnauthorized, "authentication required")
			return
		}
		var auth AdminAuth
		if h.opts.Auth != nil {
			auth = h.opts.Auth()
		}
		actor := wake.SystemActor("local")
		if auth.Token == "" || subtle.ConstantTimeCompare([]byte(token), []byte(auth.Token)) != 1 {
			if auth.Ward == nil {
				fail(w, http.StatusUnauthorized, "invalid token")
				return
			}
			id, err := auth.Ward.Verify(r.Context(), token)
			if errors.Is(err, seal.ErrKeysUnavailable) {
				fail(w, http.StatusServiceUnavailable, "Ward keys unavailable")
				return
			}
			if err != nil {
				fail(w, http.StatusUnauthorized, "invalid token")
				return
			}
			if id.IsMachine() || !id.HasRole("fleet_admin") {
				fail(w, http.StatusForbidden, "fleet_admin required")
				return
			}
			// Optionally require Ward's current role and session in addition to
			// the signed role. Fail closed if the directory cannot be reached.
			if auth.Authz != nil {
				current, err := auth.Authz.Principals(r.Context(), token)
				if err != nil && !errors.Is(err, authz.ErrDenied) {
					fail(w, http.StatusServiceUnavailable, "Ward authorization unavailable")
					return
				}
				user := current.Caller
				if err != nil || !user.Active || user.Kind != authz.KindUser || user.App != id.AppID || user.ID != id.UserID || !slices.Contains(user.Roles, "fleet_admin") {
					fail(w, http.StatusForbidden, "active fleet_admin required")
					return
				}
			}
			actor = wake.UserActor(id.UserID)
		}
		if r.Method == http.MethodPost || r.Method == http.MethodPut || r.Method == http.MethodDelete {
			if h.opts.WriteAvailable != nil && !h.opts.WriteAvailable() && !stopsAgent(r) {
				fail(w, http.StatusServiceUnavailable, "control plane unavailable")
				return
			}
			origin := wake.Origin{Actor: actor}
			if span := trace.SpanContextFromContext(r.Context()); span.IsValid() {
				origin.TraceID = span.TraceID().String()
			}
			write := r.WithContext(wake.WithOrigin(r.Context(), origin))
			u := *r.URL
			u.RawQuery = ""
			write.URL = &u
			audit.ServeHTTP(w, write)
			r.Pattern = write.Pattern
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// stopsAgent reports whether a request stops or aborts an agent.
func stopsAgent(r *http.Request) bool {
	rest, ok := strings.CutPrefix(r.URL.Path, "/api/agents/")
	if !ok || r.Method != http.MethodPost {
		return false
	}
	_, action, _ := strings.Cut(rest, "/")
	return agent.ValidAction(action) && !agent.ActionRequiresHealthyCatalog(action)
}

func (h *agentsHTTP) admission(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Limit int `json:"limit,omitempty"`
	}
	if !decodeStrict(w, r, &in) {
		return
	}
	err := h.cmds.Admission(r.Context(), agents.AdmissionCmd{Node: r.PathValue("node"), Action: r.PathValue("action"), Limit: in.Limit})
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, agent.ErrUnknownAction):
		fail(w, 404, "unknown action")
	case errors.Is(err, agent.ErrInvalidInput):
		fail(w, 400, err.Error())
	default:
		fail(w, 503, "worker control unavailable")
	}
}

func (h *agentsHTTP) info(w http.ResponseWriter, _ *http.Request) {
	info := h.queries.Info()
	info.Batches = h.opts.Batches != nil
	reply(w, http.StatusOK, info)
}

func (h *agentsHTTP) crew(w http.ResponseWriter, r *http.Request) {
	data, err := h.queries.Crew(r.Context())
	if err != nil {
		fail(w, http.StatusServiceUnavailable, "crew snapshot unavailable")
		return
	}
	reply(w, http.StatusOK, data)
}

func (h *agentsHTTP) tide(w http.ResponseWriter, _ *http.Request) {
	reply(w, http.StatusOK, h.queries.Tide())
}

func (h *agentsHTTP) tug(w http.ResponseWriter, _ *http.Request) {
	snapshot, err := h.queries.Tug()
	if err != nil {
		fail(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	reply(w, http.StatusOK, snapshot)
}

func (h *agentsHTTP) listAgents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if !q.Has("limit") && !q.Has("offset") && !q.Has("q") && !q.Has("status") && !q.Has("assignedNode") {
		reply(w, http.StatusOK, h.queries.ListAgents())
		return
	}
	limit, offset := 20, 0
	var err error
	if q.Has("limit") {
		limit, err = strconv.Atoi(q.Get("limit"))
	}
	if err != nil {
		fail(w, http.StatusBadRequest, "limit must be between 1 and 100")
		return
	}
	if q.Has("offset") {
		offset, err = strconv.Atoi(q.Get("offset"))
	}
	if err != nil {
		fail(w, http.StatusBadRequest, "offset must be non-negative")
		return
	}
	page, err := h.queries.PageAgents(agent.PageRequest{
		AssignedNode: q.Get("assignedNode"),
		Query:        q.Get("q"),
		Status:       q.Get("status"),
		Offset:       offset,
		Limit:        limit,
	})
	if err != nil {
		fail(w, http.StatusBadRequest, err.Error())
		return
	}
	reply(w, http.StatusOK, page)
}

func (h *agentsHTTP) agent(w http.ResponseWriter, r *http.Request) {
	id, action := r.PathValue("id"), r.PathValue("action")
	var out agent.Agent
	var err error
	status := http.StatusOK
	switch {
	case action != "":
		status = http.StatusNoContent
		switch action {
		case agent.ActionPrompt:
			var in struct {
				Text string `json:"text"`
			}
			if !decodeStrict(w, r, &in) {
				return
			}
			err = h.cmds.SubmitPrompt(r.Context(), agents.SubmitPromptCmd{ID: id, Text: in.Text})
		case agent.ActionStart:
			err = h.cmds.StartAgent(r.Context(), agents.StartAgentCmd{ID: id})
		case agent.ActionStop:
			err = h.cmds.StopAgent(r.Context(), agents.StopAgentCmd{ID: id})
		case agent.ActionRestart:
			err = h.cmds.RestartAgent(r.Context(), agents.RestartAgentCmd{ID: id})
		case agent.ActionAbort:
			err = h.cmds.AbortAgent(r.Context(), agents.AbortAgentCmd{ID: id})
		default:
			fail(w, http.StatusNotFound, "unknown action")
			return
		}
	case r.Method == http.MethodGet || r.Method == http.MethodHead:
		out, err = h.queries.GetAgent(id)
	case r.Method == http.MethodDelete:
		err = h.cmds.DeleteAgent(r.Context(), agents.DeleteAgentCmd{ID: id})
		status = http.StatusNoContent
	default:
		var c agent.Config
		if !decodeStrict(w, r, &c) {
			return
		}
		if r.Method == http.MethodPost {
			out, err = h.cmds.CreateAgent(r.Context(), agents.CreateAgentCmd{Config: c})
			status = http.StatusCreated
		} else {
			out, err = h.cmds.UpdateAgent(r.Context(), agents.UpdateAgentCmd{ID: id, Config: c})
		}
	}
	switch {
	case err == nil:
		reply(w, status, out)
	case errors.Is(err, agent.ErrInvalidInput):
		fail(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, agent.ErrNotFound):
		fail(w, http.StatusNotFound, "agent not found")
	case errors.Is(err, agent.ErrUnknownAction):
		fail(w, http.StatusNotFound, "unknown action")
	case errors.Is(err, agent.ErrCatalogUnavailable):
		fail(w, http.StatusServiceUnavailable, "agent catalog unavailable")
	case errors.Is(err, agent.ErrNoWorker):
		fail(w, http.StatusServiceUnavailable, "no matching worker available")
	case errors.Is(err, agent.ErrMachineAssigned):
		fail(w, http.StatusConflict, agent.ErrMachineAssigned.Error())
	case errors.Is(err, agent.ErrConflict):
		fail(w, http.StatusConflict, "operation conflicts with current state")
	default:
		fail(w, http.StatusInternalServerError, "agent operation failed")
	}
}

func (h *agentsHTTP) metrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	snap := h.queries.MetricsSnapshot()
	for _, n := range snap.Nodes {
		online := 0
		if n.Online {
			online = 1
		}
		fmt.Fprintf(w, "fleet_node_online{node=%q} %d\nfleet_node_active{node=%q} %d\nfleet_node_capacity{node=%q} %d\n", n.ID, online, n.ID, n.Active, n.ID, n.Capacity)
		available := 0
		if n.Online {
			available = max(0, n.Admission.EffectiveCapacity(n.Capacity)-n.Active)
		}
		fmt.Fprintf(w, "fleet_node_available{node=%q} %d\n", n.ID, available)
		if n.Online && n.Shared && n.MaxRuns > 0 {
			fmt.Fprintf(w, "fleet_node_max_runs{node=%q} %d\n", n.ID, n.MaxRuns)
		}
		if a := n.Admission; a != nil {
			paused := 0
			if a.Paused {
				paused = 1
			}
			fmt.Fprintf(w, "fleet_node_paused{node=%q} %d\n", n.ID, paused)
			fmt.Fprintf(w, "fleet_node_starting{node=%q} %d\n", n.ID, a.Starting)
			fmt.Fprintf(w, "fleet_node_start_failures_total{node=%q} %d\n", n.ID, a.Failures)
			fmt.Fprintf(w, "fleet_node_start_timeouts_total{node=%q} %d\n", n.ID, a.Timeouts)
		}
	}
	for _, a := range snap.Agents {
		if a.PID > 0 {
			fmt.Fprintf(w, "fleet_agent_placement{agent=%q,node=%q,template=%q} 1\n", a.ID, a.AssignedNode, a.Template)
		}
		fmt.Fprintf(w, "fleet_agent_state{agent=%q,state=%q} 1\n", a.ID, a.Status)
		if len(a.Samples) == 0 || a.PID == 0 {
			continue
		}
		p := a.Samples[len(a.Samples)-1]
		fmt.Fprintf(w, "fleet_agent_rss_bytes{agent=%q} %d\nfleet_agent_cpu_percent{agent=%q} %g\nfleet_agent_processes{agent=%q} %d\nfleet_agent_sample_timestamp_seconds{agent=%q} %d\n", a.ID, p.RSS, a.ID, p.CPU, a.ID, p.Processes, a.ID, p.At.Unix())
		if a.Template == "" {
			continue
		}
		c := p.Container
		if c == nil || time.Since(c.At) > 15*time.Second {
			fmt.Fprintf(w, "fleet_container_sample_available{agent=%q} 0\n", a.ID)
			continue
		}
		gauge := func(name string, value any) { fmt.Fprintf(w, "fleet_container_%s{agent=%q} %v\n", name, a.ID, value) }
		gauge("sample_available", 1)
		gauge("sample_timestamp_seconds", c.At.Unix())
		if c.CPU != nil {
			gauge("cpu_percent", *c.CPU)
		}
		gauge("cpu_limit_cores", c.CPULimit)
		gauge("memory_working_set_bytes", c.Memory)
		gauge("memory_limit_bytes", c.MemoryLimit)
		gauge("pids", c.PIDs)
		gauge("read_bytes_total", c.ReadBytes)
		gauge("write_bytes_total", c.WriteBytes)
	}
}

func reply(w http.ResponseWriter, status int, v any) {
	if status == http.StatusNoContent {
		w.WriteHeader(status)
		return
	}
	_ = trans.WriteJSON(w, status, v)
}

func fail(w http.ResponseWriter, status int, msg string) {
	reply(w, status, map[string]string{"error": msg})
}

func decodeStrict(w http.ResponseWriter, r *http.Request, v any) bool {
	// The Fleet contract rejects unknown fields and accepts existing clients
	// without a JSON Content-Type. trans.ReadJSON intentionally differs here.
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil || json.Unmarshal(body, v) != nil {
		fail(w, http.StatusBadRequest, "invalid JSON or request too large")
		return false
	}
	return true
}
