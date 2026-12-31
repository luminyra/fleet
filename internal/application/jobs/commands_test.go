package jobs_test

import (
	"context"
	"errors"
	"testing"

	appjobs "github.com/luminyra/fleet/internal/application/jobs"
	"github.com/luminyra/fleet/internal/domain/job"
	"github.com/luminyra/writ"
)

type fakeEngine struct {
	grant      job.Grant
	submits    int
	cancels    int
	lastEvents int
}

func (f *fakeEngine) Authenticate(token string) (job.Grant, error) {
	if token == "valid-token" {
		return f.grant, nil
	}
	return job.Grant{}, job.ErrUnauthenticated
}

func (f *fakeEngine) Submit(_ context.Context, g job.Grant, key, _, _ string) (job.Job, bool, error) {
	f.submits++
	return job.Job{ID: g.JobID(key), Status: job.StatusStarting, Version: 1}, true, nil
}

func (f *fakeEngine) Cancel(_ context.Context, _ job.Grant, id string) (job.Job, bool, error) {
	f.cancels++
	return job.Job{ID: id, Status: job.StatusCancelRequested, Version: 2}, true, nil
}

func (f *fakeEngine) Get(_ context.Context, _ job.Grant, id string) (job.Job, error) {
	return job.Job{ID: id, Status: job.StatusSucceeded, Version: 3}, nil
}

func (f *fakeEngine) ListEvents(_ context.Context, _ job.Grant, _ string, after int) ([]job.Event, error) {
	f.lastEvents = after
	return []job.Event{{Seq: after + 1, Status: job.StatusRunning}}, nil
}

func TestJobCommandsAndQueries(t *testing.T) {
	t.Parallel()
	eng := &fakeEngine{grant: job.Grant{App: "alpha", Subject: "alice", Model: "m", Template: "t"}}
	var ops []string
	cmds := &appjobs.Commands{
		Engine: eng,
		Layers: []writ.Layer{
			writ.Middleware(func(ctx context.Context, call writ.Call, next func(context.Context) error) error {
				ops = append(ops, call.Operation)
				return next(ctx)
			}),
		},
	}
	q := appjobs.Queries{Engine: eng}

	if _, err := q.Authenticate([]string{"Bearer valid-token", "Bearer valid-token"}); !errors.Is(err, job.ErrUnauthenticated) {
		t.Fatalf("expected ErrUnauthenticated for duplicate header, got %v", err)
	}
	g, err := q.Authenticate([]string{"Bearer valid-token"})
	if err != nil || g.App != "alpha" {
		t.Fatalf("unexpected grant: %+v, %v", g, err)
	}
	if _, err := cmds.CreateJob(t.Context(), appjobs.CreateJobCmd{Grant: g, RequestKey: "../bad", Prompt: "ok"}); !errors.Is(err, job.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput, got %v", err)
	}
	if eng.submits != 0 {
		t.Fatal("handler executed despite validation failure")
	}
	res, err := cmds.CreateJob(t.Context(), appjobs.CreateJobCmd{Grant: g, RequestKey: "req-1", Prompt: "hello"})
	if err != nil || !res.Created || !job.ValidID(res.Job.ID) {
		t.Fatalf("unexpected create result: %+v, %v", res, err)
	}
	if _, err := cmds.CancelJob(t.Context(), appjobs.CancelJobCmd{Grant: g, ID: "not-hex"}); !errors.Is(err, job.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	cancelRes, err := cmds.CancelJob(t.Context(), appjobs.CancelJobCmd{Grant: g, ID: res.Job.ID})
	if err != nil || !cancelRes.Cancelling {
		t.Fatalf("unexpected cancel result: %+v, %v", cancelRes, err)
	}
	if got, err := q.GetJob(t.Context(), g, res.Job.ID); err != nil || got.Status != job.StatusSucceeded {
		t.Fatalf("unexpected get result: %+v, %v", got, err)
	}
	if events, err := q.ListJobEvents(t.Context(), g, res.Job.ID, 1); err != nil || len(events) != 1 || eng.lastEvents != 1 {
		t.Fatalf("unexpected events: %+v, %v", events, err)
	}
	if len(ops) != 4 {
		t.Fatalf("expected 4 middleware invocations, got %v", ops)
	}
}
