package job_test

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/luminyra/fleet/internal/domain/job"
)

func TestJobInvariantsAndRefusals(t *testing.T) {
	t.Parallel()
	for _, err := range []error{
		job.ErrUnauthenticated,
		job.ErrInvalidInput,
		job.ErrNotFound,
		job.ErrConflict,
		job.ErrCapacityExceeded,
	} {
		if !job.IsRefusal(err) {
			t.Errorf("expected refusal for %v", err)
		}
	}
	if job.IsRefusal(job.ErrUnavailable) || job.IsRefusal(errors.New("disk full")) {
		t.Fatal("unexpected refusal")
	}

	g := job.Grant{App: "alpha", Subject: "alice", Model: "m", Template: "t"}
	id := g.JobID("req-1")
	if !job.ValidID(id) {
		t.Fatalf("invalid derived job id: %q", id)
	}
	rec := job.Record{App: g.App, Subject: g.Subject, Fingerprint: g.Fingerprint("hello", ""), Job: job.Job{ID: id}}
	rec.Transition(job.StatusStarting, time.Now())
	rec.Transition(job.StatusRunning, time.Now())
	if err := rec.Validate(id); err != nil {
		t.Fatal(err)
	}
	events, err := rec.SliceEvents(1)
	if err != nil || len(events) != 1 || events[0].Status != job.StatusRunning {
		t.Fatalf("unexpected slice: %+v, %v", events, err)
	}
	if _, err := rec.SliceEvents(-1); !errors.Is(err, job.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput, got %v", err)
	}
	if err := job.ValidateRequest("req-1", "hello", ""); err != nil {
		t.Fatal(err)
	}
	if err := job.ValidateRequest("../bad", "hello", ""); !errors.Is(err, job.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput, got %v", err)
	}
	if err := job.ValidateRequest("req-1", "hello", "user\nX-Other: 1"); !errors.Is(err, job.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput, got %v", err)
	}
}

func TestFingerprint(t *testing.T) {
	t.Parallel()
	g := job.Grant{Model: "m", Template: "t"}
	// Records written before jobs named a user must still match a retry.
	if got := g.Fingerprint("hello", ""); got != fmt.Sprintf("%x", sha256.Sum256([]byte("t\x00m\x00hello"))) {
		t.Fatal("fingerprint of a job without a user changed")
	}
	seen := map[string]bool{g.Fingerprint("hello", ""): true}
	for _, user := range []string{"usr_1", "usr_2"} {
		if fp := g.Fingerprint("hello", user); seen[fp] {
			t.Fatal("user missing from the fingerprint")
		} else {
			seen[fp] = true
		}
	}
}
