// Package jobs runs private one-shot Keel jobs in Atoll. The caller
// authenticates a fixed scope. It cannot administer agents or choose a host.
package jobs

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/luminyra/codec/json"
	"github.com/luminyra/fleet/internal/adapter/persistence"
	appjobs "github.com/luminyra/fleet/internal/application/jobs"
	"github.com/luminyra/fleet/internal/core"
	domjob "github.com/luminyra/fleet/internal/domain/job"
	porthttp "github.com/luminyra/fleet/internal/port/http"
)

var _ appjobs.Engine = (*Service)(nil)

// Config is supplied only by the operator, never by a job request.
type Config struct {
	Dir      string
	Grants   string
	Reserved []string
	Capacity int
	Validate func(core.Config) error
	Start    core.Start
}

type Service struct {
	dir      string
	store    *persistence.JobStore
	grants   map[[32]byte]grant
	start    core.Start
	capacity int

	mu      sync.Mutex
	closed  bool
	active  map[string]context.CancelFunc
	loads   map[string]int
	workers sync.WaitGroup
}

func grantConfig(g grant) core.Config {
	return core.Config{Name: "job", Model: g.Model, Template: g.Template, Workspace: "/work"}
}

// Open requires exclusive ownership of the private Fleet data directory.
// The scope and the permitted sandbox configuration travel with each key.
func Open(cfg Config) (*Service, error) {
	var grants []grant
	if cfg.Capacity < 1 || cfg.Validate == nil || cfg.Start == nil || !filepath.IsAbs(cfg.Dir) ||
		json.Unmarshal([]byte(cfg.Grants), &grants) != nil || len(grants) == 0 {
		return nil, errors.New("invalid Fleet job configuration")
	}
	dir := filepath.Join(cfg.Dir, "jobs")
	s := &Service{
		dir:      dir,
		store:    persistence.NewJobStore(dir),
		capacity: cfg.Capacity,
		start:    cfg.Start,
		grants:   make(map[[32]byte]grant),
		active:   make(map[string]context.CancelFunc),
		loads:    make(map[string]int),
	}
	seen := make(map[string]bool)
	for _, key := range cfg.Reserved {
		seen[key] = true
	}
	scopeLimit := make(map[string]int)
	for _, g := range grants {
		if !domjob.ValidIdentifier(g.App) || !domjob.ValidIdentifier(g.Subject) ||
			!domjob.ValidToken(g.Token) || seen[g.Token] || g.Template == "" || cfg.Validate(grantConfig(g)) != nil {
			return nil, errors.New("invalid job grant or reused credential")
		}
		if g.MaxConcurrent == 0 {
			g.MaxConcurrent = cfg.Capacity
		}
		scope := g.Scope()
		if g.MaxConcurrent < 1 || g.MaxConcurrent > cfg.Capacity || (scopeLimit[scope] != 0 && scopeLimit[scope] != g.MaxConcurrent) {
			return nil, errors.New("invalid job concurrency limit for scope")
		}
		scopeLimit[scope] = g.MaxConcurrent
		seen[g.Token] = true
		hash := domjob.Digest(g.Token)
		g.Token = ""
		s.grants[hash] = g
	}
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(s.dir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("Fleet jobs need a private directory")
	}
	return s, nil
}

// Close stops the children and drains their last events before releasing the directory.
func (s *Service) Close() {
	s.mu.Lock()
	s.closed = true
	for _, stop := range s.active {
		stop()
	}
	s.mu.Unlock()
	s.workers.Wait()
}

// Commands returns the typed writ.Command control plane for one-shot jobs.
func (s *Service) Commands() *appjobs.Commands {
	return &appjobs.Commands{Engine: s}
}

// Queries returns the direct read-only query interface for one-shot jobs.
func (s *Service) Queries() appjobs.Queries {
	return appjobs.Queries{Engine: s}
}

// Handler exposes the /v1/jobs* HTTP endpoints backed by the CQS control plane.
func (s *Service) Handler() http.Handler {
	return porthttp.JobsHandler(s.Commands(), s.Queries())
}

// Authenticate resolves a bearer token to its configured Grant.
func (s *Service) Authenticate(bearerToken string) (grant, error) {
	g, ok := s.grants[domjob.Digest(bearerToken)]
	if !ok {
		return grant{}, domjob.ErrUnauthenticated
	}
	return g, nil
}

// Submit creates a new one-shot job or replays an identical idempotent request.
func (s *Service) Submit(_ context.Context, g grant, requestKey, prompt, user string) (job, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return job{}, false, domjob.ErrUnavailable
	}
	id := g.JobID(requestKey)
	fp := g.Fingerprint(prompt, user)
	rec, err := s.read(id)
	if errors.Is(err, os.ErrNotExist) {
		if len(s.active) >= s.capacity || s.loads[g.Scope()] >= g.MaxConcurrent {
			return job{}, false, domjob.ErrCapacityExceeded
		}
		rec = record{App: g.App, Subject: g.Subject, Fingerprint: fp, Job: job{ID: id}}
		if err = s.save(&rec, domjob.StatusStarting); err != nil {
			return job{}, false, domjob.ErrUnavailable
		}
		ctx, stop := context.WithTimeout(context.Background(), 15*time.Minute)
		s.active[id] = stop
		s.loads[g.Scope()]++
		s.workers.Go(func() { defer stop(); s.run(ctx, id, g, prompt, user) })
		return rec.Job, true, nil
	}
	if err != nil {
		return job{}, false, domjob.ErrUnavailable
	}
	if !rec.OwnedBy(g.App, g.Subject) {
		return job{}, false, domjob.ErrNotFound
	}
	if rec.Fingerprint != fp {
		return job{}, false, domjob.ErrConflict
	}
	return rec.Job, false, nil
}

// Cancel requests cancellation of an active job owned by g, or returns its
// terminal state when already finished.
func (s *Service) Cancel(_ context.Context, g grant, id string) (job, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return job{}, false, domjob.ErrUnavailable
	}
	rec, err := s.read(id)
	if errors.Is(err, os.ErrNotExist) {
		return job{}, false, domjob.ErrNotFound
	}
	if err != nil {
		return job{}, false, domjob.ErrUnavailable
	}
	if !rec.OwnedBy(g.App, g.Subject) {
		return job{}, false, domjob.ErrNotFound
	}
	if stop := s.active[id]; stop != nil {
		if rec.Job.Status != domjob.StatusCancelRequested {
			if err = s.save(&rec, domjob.StatusCancelRequested); err != nil {
				return job{}, false, domjob.ErrUnavailable
			}
			stop()
		}
		return rec.Job, true, nil
	}
	return rec.Job, false, nil
}

// Get loads a job owned by g.
func (s *Service) Get(_ context.Context, g grant, id string) (job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return job{}, domjob.ErrUnavailable
	}
	rec, err := s.read(id)
	if errors.Is(err, os.ErrNotExist) {
		return job{}, domjob.ErrNotFound
	}
	if err != nil {
		return job{}, domjob.ErrUnavailable
	}
	if !rec.OwnedBy(g.App, g.Subject) {
		return job{}, domjob.ErrNotFound
	}
	return rec.Job, nil
}

// ListEvents loads status transition events strictly after cursor for a job owned by g.
func (s *Service) ListEvents(_ context.Context, g grant, id string, after int) ([]event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, domjob.ErrUnavailable
	}
	rec, err := s.read(id)
	if errors.Is(err, os.ErrNotExist) {
		return nil, domjob.ErrNotFound
	}
	if err != nil {
		return nil, domjob.ErrUnavailable
	}
	if !rec.OwnedBy(g.App, g.Subject) {
		return nil, domjob.ErrNotFound
	}
	return rec.SliceEvents(after)
}
