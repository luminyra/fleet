// Package api exposes the local Keel supervisor to trusted operators.
package api

import (
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"

	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/luminyra/codec/json"
	"github.com/luminyra/errs"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/manager"
	"github.com/luminyra/seal"
	"github.com/luminyra/sl"
	"github.com/luminyra/trans"
	"github.com/luminyra/wake"
	"github.com/luminyra/ward/authz"
	ward "github.com/luminyra/ward/sdk"
	"go.opentelemetry.io/otel/trace"
)

var ErrNoWorker = errs.Sentinel("no matching worker available")

type Server struct {
	TugSnapshot string
	Scheduler   Scheduler
	Manager     *manager.Manager
	Telemetry   http.Handler
	Storage     string
	Templates   []string
	Nodes       func() []core.Node
	Root        string
	Models      []string
	Token       string
	Ward        *ward.Verifier
	Authz       *authz.Client
}

// Directory resolves existing directories before checking the operator's scope.
func Directory(path string) (string, error) {
	if !filepath.IsAbs(path) {
		return "", errors.New("workspace must be absolute")
	}
	p, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", errors.New("directory unavailable")
	}
	info, err := os.Stat(p)
	if err != nil || !info.IsDir() {
		return "", errors.New("directory unavailable")
	}
	return p, nil
}

func Within(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && filepath.IsLocal(rel)
}

// Validate is also called at launch so a changed symlink or model allowlist
// cannot silently grant a persisted agent a different workspace or provider.
func (s *Server) Validate(c core.Config) error {
	if !c.ValidBerthMachine() {
		return errors.New("invalid Berth machine ID")
	}
	if strings.TrimSpace(c.Name) == "" || len(c.Name) > 120 || strings.IndexFunc(c.Name, unicode.IsControl) >= 0 {
		return errors.New("invalid name")
	}
	if !slices.Contains(s.Models, c.Model) {
		return errors.New("model not allowed")
	}
	if c.Node != "" {
		if s.Nodes == nil {
			return errors.New("no remote workers configured")
		}
		if c.Node != "auto" && !slices.ContainsFunc(s.Nodes(), func(n core.Node) bool { return n.ID == c.Node }) {
			return errors.New("unknown node")
		}
	}
	if c.Template != "" {
		if c.Workspace != "/work" {
			return errors.New("sandbox workspace must be /work")
		}
		if c.Node == "" && !slices.Contains(s.Templates, c.Template) {
			return errors.New("template not allowed")
		}
		if c.Node != "" && !slices.ContainsFunc(s.Nodes(), func(n core.Node) bool {
			return (c.Node == "auto" || c.Node == n.ID) && slices.Contains(n.Templates, c.Template)
		}) {
			return errors.New("template not available on worker")
		}
		return nil
	}
	if c.Node != "" {
		if !filepath.IsLocal(c.Workspace) || strings.ContainsAny(c.Workspace, "\\\x00") || filepath.Clean(c.Workspace) != c.Workspace {
			return errors.New("invalid relative worker workspace")
		}
		return nil
	}
	dir, err := Directory(c.Workspace)
	if err != nil || !Within(s.Root, dir) || dir != c.Workspace {
		return errors.New("invalid workspace")
	}
	return nil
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
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	// The Fleet contract rejects unknown fields and accepts existing clients
	// without a JSON Content-Type. trans.ReadJSON intentionally differs here.
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil || json.Unmarshal(body, v) != nil {
		fail(w, 400, "invalid JSON or request too large")
		return false
	}
	return true
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/crew", s.crew)
	mux.HandleFunc("GET /api/tide", s.tide)
	if s.TugSnapshot != "" {
		mux.HandleFunc("GET /api/tug", s.tug)
	}
	mux.HandleFunc("GET /api/info", func(w http.ResponseWriter, r *http.Request) {
		nodes := []core.Node{}
		if s.Nodes != nil {
			nodes = append(nodes, s.Nodes()...)
		}
		storage := s.Storage
		if storage == "" {
			storage = "memory"
		}
		reply(w, 200, map[string]any{"storage": storage, "root": s.Root, "models": s.Models, "nodes": nodes, "templates": append([]string{}, s.Templates...)})
	})
	mux.HandleFunc("GET /api/agents", func(w http.ResponseWriter, r *http.Request) {
		agents := s.Manager.List()
		if agents == nil {
			agents = []core.Agent{}
		}
		reply(w, 200, agents)
	})
	mux.HandleFunc("GET /api/metrics", s.metrics)
	if s.Telemetry != nil {
		mux.Handle("GET /api/telemetry", s.Telemetry)
	}
	for _, pattern := range []string{"GET /api/agents/{id}", "POST /api/agents", "PUT /api/agents/{id}", "DELETE /api/agents/{id}", "POST /api/agents/{id}/{action}"} {
		mux.HandleFunc(pattern, s.agent)
	}
	// Only write operations are audited. Exclude the entire query because
	// Fleet has no query parameters to log and values may be sensitive.
	audit := sl.HTTPMiddleware(slog.Default(), sl.HTTPConfig{})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		actor := wake.OriginFrom(r.Context()).Actor
		sl.AddRequestAttrs(r.Context(), slog.String("actor", actor.ID), slog.String("actor_kind", string(actor.Kind)))
		mux.ServeHTTP(w, r)
		sl.AddRequestAttrs(r.Context(), slog.String("agent", r.PathValue("id")), slog.String("action", r.PathValue("action")))
	}))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || token == "" {
			fail(w, 401, "authentication required")
			return
		}
		actor := wake.SystemActor("local")
		if s.Token == "" || subtle.ConstantTimeCompare([]byte(token), []byte(s.Token)) != 1 {
			if s.Ward == nil {
				fail(w, 401, "invalid token")
				return
			}
			id, err := s.Ward.Verify(r.Context(), token)
			if errors.Is(err, seal.ErrKeysUnavailable) {
				fail(w, 503, "Ward keys unavailable")
				return
			}
			if err != nil {
				fail(w, 401, "invalid token")
				return
			}
			if id.IsMachine() || !slices.Contains(id.Roles, "fleet_admin") {
				fail(w, 403, "fleet_admin required")
				return
			}
			// Optionally require Ward's current role and session in addition to
			// the signed role. Fail closed if the directory cannot be reached.
			if s.Authz != nil {
				current, err := s.Authz.Principals(r.Context(), token)
				if err != nil && !errors.Is(err, authz.ErrDenied) {
					fail(w, 503, "Ward authorization unavailable")
					return
				}
				user := current.Caller
				if err != nil || !user.Active || user.Kind != authz.KindUser || user.App != id.AppID || user.ID != id.UserID || !slices.Contains(user.Roles, "fleet_admin") {
					fail(w, 403, "active fleet_admin required")
					return
				}
			}
			actor = wake.UserActor(id.UserID)
		}
		if r.Method == "POST" || r.Method == "PUT" || r.Method == "DELETE" {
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

func (s *Server) agent(w http.ResponseWriter, r *http.Request) {
	id, action := r.PathValue("id"), r.PathValue("action")
	var agent core.Agent
	var err error
	status := 200
	switch {
	case action != "":
		var in struct {
			Text string `json:"text"`
		}
		switch action {
		case "prompt":
			if !decode(w, r, &in) {
				return
			}
			if strings.TrimSpace(in.Text) == "" {
				fail(w, 400, "empty prompt")
				return
			}
		case "start", "restart", "stop", "abort":
		default:
			fail(w, 404, "unknown action")
			return
		}
		err = s.Manager.ActionContext(r.Context(), id, action, in.Text)
		status = 204
	case r.Method == "GET" || r.Method == "HEAD":
		agent, err = s.Manager.Get(id)
	case r.Method == "DELETE":
		err = s.Manager.DeleteContext(r.Context(), id)
		status = 204
	default:
		var c core.Config
		if !decode(w, r, &c) {
			return
		}
		c.Name = strings.TrimSpace(c.Name)
		if c.Node == "" && c.Template == "" {
			c.Workspace, err = Directory(c.Workspace)
		}
		if err != nil {
			fail(w, 400, err.Error())
			return
		}
		if err = s.Validate(c); err != nil {
			fail(w, 400, err.Error())
			return
		}
		if r.Method == "POST" {
			agent, err = s.Manager.CreateContext(r.Context(), c)
			status = 201
		} else {
			agent, err = s.Manager.UpdateContext(r.Context(), id, c)
		}
	}
	switch {
	case err == nil:
		reply(w, status, agent)
	case errors.Is(err, manager.ErrNotFound):
		fail(w, 404, "agent not found")
	case errors.Is(err, manager.ErrCatalogUnavailable):
		fail(w, 503, "agent catalog unavailable")
	case errors.Is(err, ErrNoWorker):
		fail(w, 503, "no matching worker available")
	case errors.Is(err, manager.ErrMachineAssigned):
		fail(w, 409, manager.ErrMachineAssigned.Error())
	case errors.Is(err, manager.ErrConflict):
		fail(w, 409, "operation conflicts with current state")
	default:
		fail(w, 500, "agent operation failed")
	}
}

func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	if s.Nodes != nil {
		for _, n := range s.Nodes() {
			online := 0
			if n.Online {
				online = 1
			}
			fmt.Fprintf(w, "fleet_node_online{node=%q} %d\nfleet_node_active{node=%q} %d\nfleet_node_capacity{node=%q} %d\n", n.ID, online, n.ID, n.Active, n.ID, n.Capacity)
		}
	}
	for _, a := range s.Manager.List() {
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
