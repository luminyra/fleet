package fleet_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/luminyra/fleet/sdk/go"
)

func TestCreateAndWait(t *testing.T) {
	const body = `{"requestKey":"r1","prompt":"hello"}`
	const done = `{"id":"j","status":"succeeded","version":3,"result":"ok"}`
	_, jobs := serve(t,
		exchange{"POST /v1/jobs", body, 202, `{"id":"j","status":"starting","version":1}`},
		exchange{"GET /v1/jobs/j", "", 200, `{"id":"j","status":"running","version":2}`},
		exchange{"GET /v1/jobs/j", "", 200, done},
		exchange{"POST /v1/jobs", body, 200, done},
		exchange{"POST /v1/jobs", body, 202, `{"id":"k","status":"starting","version":1}`},
		exchange{"GET /v1/jobs/k", "", 503, "{}"},
	)
	for _, want := range []bool{true, false} {
		got, created, err := jobs.CreateAndWait(t.Context(), "r1", "hello", time.Millisecond)
		check(t, err)
		if created != want || got.Result != "ok" || !got.Terminal() {
			t.Fatalf("created=%v, job=%+v", created, got)
		}
	}
	job, created, err := jobs.CreateAndWait(t.Context(), "r1", "hello", 0)
	var api *fleet.Error
	if !created || job.ID != "k" || !errors.As(err, &api) || api.StatusCode != 503 {
		t.Fatalf("lost accepted job on read failure: %+v %v %v", job, created, err)
	}
}

func TestCancelAndWait(t *testing.T) {
	_, jobs := serve(t,
		exchange{"DELETE /v1/jobs/j", "", 202, `{"id":"j","status":"cancel_requested","version":3}`},
		exchange{"GET /v1/jobs/j", "", 200, `{"id":"j","status":"unknown","version":4}`},
		exchange{"DELETE /v1/jobs/k", "", 200, `{"id":"k","status":"succeeded","version":3}`},
		exchange{"GET /v1/jobs/l", "", 200, `{"id":"l","status":"failed","version":2}`},
	)
	job, err := jobs.CancelAndWait(t.Context(), "j", 0)
	check(t, err)
	if job.Status != "unknown" {
		t.Fatal(job)
	}
	job, err = jobs.CancelAndWait(t.Context(), "k", 0)
	check(t, err)
	if job.Status != "succeeded" {
		t.Fatal(job)
	}
	job, err = jobs.Wait(t.Context(), "l", 0)
	check(t, err)
	if job.Status != "failed" {
		t.Fatal(job)
	}
}

func TestWatchResumeAndFinishBetweenReads(t *testing.T) {
	status := exchange{"GET /v1/jobs/j", "", 200, `{"id":"j","status":"running","version":2}`}
	done := exchange{"GET /v1/jobs/j", "", 200, `{"id":"j","status":"cancelled","version":4}`}
	_, jobs := serve(t,
		status,
		exchange{"GET /v1/jobs/j/events?after=1", "", 200, `{"events":[{"seq":2,"status":"running"}]}`},
		status,
		exchange{"GET /v1/jobs/j", "", 200, `{"id":"j","status":"cancel_requested","version":3}`},
		exchange{"GET /v1/jobs/j/events?after=2", "", 200, `{"events":[{"seq":3,"status":"cancel_requested"},{"seq":4,"status":"cancelled"}]}`},
		done, done,
	)
	var seen []int
	visit := func(e fleet.JobEvent) error { seen = append(seen, e.Seq); return nil }
	job, err := jobs.Watch(t.Context(), "j", 1, time.Millisecond, visit)
	check(t, err)
	if job.Status != "cancelled" || !slices.Equal(seen, []int{2, 3, 4}) {
		t.Fatalf("job=%+v, events=%v", job, seen)
	}
	_, err = jobs.Watch(t.Context(), "j", 4, 0, visit)
	check(t, err)
}

func TestWatchStopsWithoutRemoteCancellation(t *testing.T) {
	first := exchange{"GET /v1/jobs/j", "", 200, `{"id":"j","status":"starting","version":1}`}
	last := exchange{"GET /v1/jobs/j", "", 200, `{"id":"j","status":"failed","version":2}`}
	_, jobs := serve(t,
		first, exchange{"GET /v1/jobs/j/events?after=0", "", 200, `{"events":[{"seq":1,"status":"starting"}]}`},
		last, exchange{"GET /v1/jobs/j/events?after=0", "", 200, `{"events":[{"seq":1,"status":"starting"},{"seq":2,"status":"failed"}]}`},
		last, exchange{"GET /v1/jobs/j/events?after=0", "", 200, `{"events":[{"seq":2,"status":"failed"}]}`},
		last, exchange{"GET /v1/jobs/j/events?after=1", "", 200, `{"events":[]}`},
		last,
	)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	job, err := jobs.Watch(ctx, "j", 0, time.Hour, func(fleet.JobEvent) error { stop(); return nil })
	if !errors.Is(err, context.Canceled) || job.Status != "starting" {
		t.Fatalf("job=%+v, error=%v", job, err)
	}
	failed := errors.New("checkpoint failed")
	var seen []int
	visit := func(e fleet.JobEvent) error { seen = append(seen, e.Seq); return failed }
	_, err = jobs.Watch(t.Context(), "j", 0, 0, visit)
	if !errors.Is(err, failed) || !slices.Equal(seen, []int{1}) {
		t.Fatalf("events=%v, error=%v", seen, err)
	}
	for _, after := range []int{0, 1, 3} {
		if _, err := jobs.Watch(t.Context(), "j", after, 0, visit); err == nil || len(seen) != 1 {
			t.Fatalf("invalid history delivered at cursor %d", after)
		}
	}
}

func TestInvalidWaitOptionsDoNotSubmitOrCancel(t *testing.T) {
	_, jobs := serve(t)
	ctx := t.Context()
	_, _, createErr := jobs.CreateAndWait(ctx, "k", "hello", -1)
	_, cancelErr := jobs.CancelAndWait(ctx, "j", -1)
	_, waitErr := jobs.Wait(ctx, "j", -1)
	_, watchErr := jobs.Watch(ctx, "j", 0, 0, nil)
	_, cursorErr := jobs.Watch(ctx, "j", -1, 0, func(fleet.JobEvent) error { return nil })
	if createErr == nil || cancelErr == nil || waitErr == nil || watchErr == nil || cursorErr == nil {
		t.Fatal("accepted invalid polling options")
	}
}
