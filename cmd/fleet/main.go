// Command fleet manages local Keel agents for trusted operators.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/luminyra/codec/json"
	"github.com/luminyra/errs"
	"github.com/luminyra/fleet/internal/api"
	"github.com/luminyra/fleet/internal/cluster"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/identity"
	"github.com/luminyra/fleet/internal/jobs"
	"github.com/luminyra/fleet/internal/manager"
	"github.com/luminyra/fleet/internal/runner"
	"github.com/luminyra/fleet/internal/sandbox"
	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/sl"
	"github.com/luminyra/srv"
	"github.com/luminyra/trans"
	"github.com/luminyra/ward/authz"
	ward "github.com/luminyra/ward/sdk/go"
)

func main() { srv.Main(run) }

func run(ctx context.Context) (result error) {
	if len(os.Args) > 1 && os.Args[1] == "enroll" {
		return enroll(ctx, os.Args[2:], os.Stdin, os.Stdout)
	}
	if len(os.Args) == 5 && os.Args[1] == "hosted" {
		return sandbox.RunHosted(ctx, os.Args[2], os.Args[3], os.Args[4], os.Stdin, os.Stdout)
	}
	if len(os.Args) == 4 && os.Args[1] == "sandbox" {
		return sandbox.Run(ctx, os.Args[2], os.Args[3], os.Stdin, os.Stdout)
	}
	cfg, err := loadConfig(os.Args[1:], os.LookupEnv)
	if err != nil {
		return srv.UsageError(err)
	}
	logger := sl.New(os.Stderr, cfg.Log, telemetry.LogMiddleware(), sl.FormatMiddleware(
		sl.Redact("database_url", "worker_token", "workers", "job_grants"),
	))
	slog.SetDefault(logger)
	host, _, err := net.SplitHostPort(cfg.Listen)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		return errors.New("listen must use a loopback IP")
	}
	s := api.Server{TugSnapshot: cfg.TugSnapshot}

	if cfg.Worker == "" {
		if err := authenticate(&s, cfg); err != nil {
			return err
		}
	}
	if cfg.Templates != "" {
		origin := os.Getenv("FLEET_ATOLL_URL")
		u, e := url.Parse(origin)
		if e != nil || !identity.Endpoint(origin) || strings.Trim(u.Path, "/") != "" {
			return errors.New("templates require HTTPS or loopback FLEET_ATOLL_URL without a path, query or fragment")
		}
		if err := identity.ValidateAtoll(); err != nil {
			return errs.Wrap(err, "Atoll credentials")
		}
		for t := range strings.SplitSeq(cfg.Templates, ",") {
			t = strings.TrimSpace(t)
			if t == "" || len(t) > 128 || strings.ContainsAny(t, "/\\\x00") {
				return errors.New("invalid template")
			}
			if !slices.Contains(s.Templates, t) {
				s.Templates = append(s.Templates, t)
			}
		}
	}

	for model := range strings.SplitSeq(cfg.Models, ",") {
		model = strings.TrimSpace(model)
		if model == "" || len(model) > 256 || strings.HasPrefix(model, "-") {
			return errors.New("provide -models")
		}
		s.Models = append(s.Models, model)
	}
	s.Root, err = api.Directory(cfg.Root)
	if err != nil {
		return errs.Wrap(err, "root")
	}
	var exe string
	switch cfg.Runtime {
	case "process":
		exe, err = exec.LookPath(cfg.Keel)
		if err != nil {
			return err
		}
		exe, err = filepath.Abs(exe)
		if err != nil {
			return err
		}
	case "shared":
		if cfg.MaxRuns < 1 || cfg.MaxRuns > 256 {
			return errors.New("max-runs must be between 1 and 256")
		}
	default:
		return errors.New("runtime must be process or shared")
	}
	if !filepath.IsAbs(cfg.Data) {
		return errors.New("provide an absolute -data directory")
	}
	if err = os.MkdirAll(cfg.Data, 0700); err != nil {
		return err
	}
	dir, err := api.Directory(cfg.Data)
	if err != nil {
		return err
	}
	if api.Within(dir, s.Root) || api.Within(s.Root, dir) {
		return errors.New("data and workspace roots must be disjoint")
	}
	info, err := os.Stat(dir)
	if err != nil || info.Mode().Perm()&0077 != 0 {
		return errors.New("data directory must be private (0700)")
	}
	lock, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return errs.Wrap(err, "lock data directory")
	}
	start := runner.New(exe, dir)
	if cfg.Runtime == "shared" {
		start = runner.Shared(dir, cfg.MaxRuns, start)
	}
	if cfg.Worker != "" {
		if cfg.JobGrants != "" {
			return errors.New("job grants are only available on the coordinator")
		}
		node := core.Node{Shared: cfg.Runtime == "shared", Capacity: cfg.Capacity, Models: s.Models, Templates: s.Templates}
		if node.Shared {
			node.MaxRuns = cfg.MaxRuns
		}
		if os.Getenv("FLEET_BERTH_URL") != "" {
			node.BerthBindings, err = identity.BerthBindings(dir)
			if err != nil {
				return errs.Wrap(err, "Berth worker bindings")
			}
		}
		return cluster.Run(ctx, cfg.Worker, cfg.WorkerToken, node, func(id string, c core.Config, emit func(core.Event)) (core.Process, error) {
			c.Node = ""
			if c.Template == "" {
				resolved, err := workerPath(s.Root, c.Workspace)
				if err != nil {
					return nil, err
				}
				c.Workspace = resolved
			}
			if err := s.Validate(c); err != nil {
				return nil, err
			}
			return start(id, c, emit)
		})
	}
	mux := http.NewServeMux()
	if cfg.JobGrants != "" {
		service, err := openJobs(cfg, dir, &s, start)
		if err != nil {
			return err
		}
		defer service.Close()
		handler := service.Handler()
		mux.Handle("/v1/jobs", handler)
		mux.Handle("/v1/jobs/", handler)
	}
	hub, err := openHub(ctx, cfg, &s, mux)
	if err != nil {
		return err
	}
	if hub != nil {
		defer hub.Close()
	}
	ins, err := telemetry.Setup(ctx, telemetry.Config{Prometheus: true}, telemetry.WithService("fleet", srv.Version()))
	if err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		result = errors.Join(result, ins.Shutdown(stop))
	}()
	s.Telemetry = ins.PrometheusHandler()
	server := srv.HTTP(cfg.Listen, &http.Server{
		Handler:           ins.HTTP(trans.Recover(logger)(mux)),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
		WriteTimeout: 45 * time.Second, IdleTimeout: time.Minute,
	})
	app, err := srv.New(srv.Config{OnEvent: func(e srv.Event) {
		if e.Kind == srv.EventReady {
			logger.Info("Fleet on http://" + server.Addr().String())
		}
	}})
	if err != nil {
		return err
	}
	if hub != nil {
		app.Check("crew", func(ctx context.Context) error {
			if !hub.Healthy(ctx) {
				return errors.New("Crew unavailable")
			}
			return nil
		})
	}
	s.Manager, err = manager.Open(ctx, dir, func(id string, c core.Config, emit func(core.Event)) (core.Process, error) {
		if err := s.Validate(c); err != nil {
			return nil, err
		}
		if c.Node != "" {
			proc, err := hub.Start(id, c, emit)
			if errors.Is(err, cluster.ErrUnavailable) {
				return nil, api.ErrNoWorker
			}
			return proc, err
		}
		return start(id, c, emit)
	}, hub)
	if err != nil {
		return err
	}
	if hub != nil {
		if err := hub.BindPolicies(ctx, s.Manager.Controls()); err != nil {
			_ = s.Manager.Close()
			return err
		}
	}
	mux.Handle("/api/", s.Handler())
	mux.Handle("GET /startz", app.StartedHandler())
	mux.Handle("GET /readyz", app.ReadyHandler())
	mux.Handle("GET /livez", srv.LiveHandler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if app.Probe(r.Context()) != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	// Reverse shutdown order keeps Crew reachable for worker stop and
	// Atoll cleanup acknowledgements while the manager drains.
	app.Add(srv.Serve("http", server), srv.Cleanup("agents", func(context.Context) error {
		return s.Manager.Close()
	}), srv.Worker("recovery", s.Manager.Reconcile))
	if hub != nil {
		app.Add(srv.Worker("ownership", untilLost(hub.Lost(), s.Manager.Close)))
	}
	return app.Run(ctx)
}

// untilLost ends the process with an error when it loses the database, so
// that its supervisor starts it again. stop comes first: the next coordinator
// may start the agents that still run here.
func untilLost(lost <-chan struct{}, stop func() error) func(context.Context) error {
	return func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return nil
		case <-lost:
			return errors.Join(errors.New("lost the PostgreSQL ownership lock"), stop())
		}
	}
}

// Backend tokens must never double as an operator or a worker credential.
func openJobs(cfg config, dir string, s *api.Server, start core.Start) (*jobs.Service, error) {
	reserved := []string{cfg.Token, cfg.WorkerToken, os.Getenv("FLEET_ATOLL_TOKEN")}
	if cfg.Workers != "" {
		var workers map[string]string
		if json.Unmarshal([]byte(cfg.Workers), &workers) != nil {
			return nil, errors.New("invalid worker credentials")
		}
		for _, key := range workers {
			reserved = append(reserved, key)
		}
	}
	return jobs.Open(jobs.Config{
		Dir: dir, Grants: cfg.JobGrants, Reserved: reserved, Capacity: cfg.Capacity,
		Validate: s.Validate, Start: start,
	})
}

// A local PostgreSQL catalog uses the same single-owner connection as a
// remote coordinator. Only configured workers enable remote placement.
func openHub(ctx context.Context, cfg config, s *api.Server, mux *http.ServeMux) (*cluster.Hub, error) {
	var tokens map[string]string
	if cfg.Workers != "" {
		if json.Unmarshal([]byte(cfg.Workers), &tokens) != nil || len(tokens) == 0 {
			return nil, errors.New("FLEET_WORKERS must map node IDs to worker tokens or Ward machine IDs")
		}
		for _, v := range tokens {
			if v == s.Token {
				return nil, errors.New("worker token must not match administrator token")
			}
		}
	}
	var hub *cluster.Hub
	var err error
	switch {
	case cfg.DatabaseURL != "":
		hub, err = cluster.NewPostgres(ctx, tokens, cfg.DatabaseURL)
		s.Storage = "postgres"
	case len(tokens) > 0:
		hub, err = cluster.New(tokens)
	default:
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(tokens) > 0 {
		s.Scheduler = hub
		s.Nodes = hub.Nodes
		s.SetAdmission = hub.SetAdmission
		s.ControlPlane = hub.ControlPlane
		s.WriteAvailable = hub.WriteAvailable
		mux.Handle("/crew/", http.StripPrefix("/crew", hub))
	}
	return hub, nil
}

func authenticate(s *api.Server, cfg config) error {
	s.Token = cfg.Token
	var err error
	if s.Token != "" && len(s.Token) < 32 {
		return errors.New("FLEET_TOKEN needs at least 32 bytes")
	}
	issuer, app := cfg.WardIssuer, cfg.WardApp
	if cfg.WardAuthz || issuer != "" || app != "" {
		if issuer == "" || app == "" {
			return errors.New("set both FLEET_WARD_ISSUER and FLEET_WARD_APP")
		}
		if cfg.WardAuthz {
			s.Authz, err = authz.NewClient(issuer)
			if err != nil {
				return err
			}
		}
		s.Ward, err = ward.NewVerifier(ward.VerifierConfig{Issuer: issuer, Apps: []string{app}})
		if err != nil {
			return err
		}
	}
	if s.Token == "" && s.Ward == nil {
		return errors.New("configure FLEET_TOKEN or Ward")
	}

	return nil
}

func workerPath(root, relative string) (string, error) {
	if !filepath.IsLocal(relative) || filepath.Clean(relative) != relative {
		return "", errors.New("invalid worker path")
	}
	dir, err := api.Directory(filepath.Join(root, relative))
	if err != nil || !api.Within(root, dir) {
		return "", errors.New("workspace outside worker root")
	}
	return dir, nil
}
