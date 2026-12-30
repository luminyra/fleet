package fleet

import (
	"context"
	"errors"
	"time"
)

// Wait polls immediately and then at interval (zero selects one second).
// All terminal outcomes, including failed and unknown, are returned as jobs.
// On error it returns the last snapshot, if any. Cancelling ctx only stops
// the local wait. Set a deadline on ctx to bound the entire operation.
func (j *Jobs) Wait(ctx context.Context, id string, interval time.Duration) (Job, error) {
	return j.poll(ctx, id, Job{}, interval, 0, nil)
}

// Watch waits like Wait, delivering transitions strictly after the saved
// sequence (zero for all) in order. visit runs synchronously. Save event.Seq
// after handling each event successfully; an error stops delivery immediately.
// A returned snapshot's Version is not a delivery acknowledgement.
func (j *Jobs) Watch(ctx context.Context, id string, after int, interval time.Duration, visit func(JobEvent) error) (Job, error) {
	if after < 0 || visit == nil {
		return Job{}, errors.New("fleet: Watch requires a nonnegative cursor and a callback")
	}
	return j.poll(ctx, id, Job{}, interval, after, visit)
}

// CreateAndWait submits once, preserving Create's created flag even if a
// subsequent read fails. A replay of a completed job needs no further calls.
func (j *Jobs) CreateAndWait(ctx context.Context, requestKey, prompt string, interval time.Duration) (Job, bool, error) {
	if interval < 0 {
		return Job{}, false, errInterval
	}
	job, created, err := j.Create(ctx, requestKey, prompt)
	if err != nil || job.Terminal() {
		return job, created, err
	}
	job, err = j.poll(ctx, job.ID, job, interval, 0, nil)
	return job, created, err
}

// CancelAndWait explicitly requests cancellation once. A job may still
// succeed before cancellation takes effect.
func (j *Jobs) CancelAndWait(ctx context.Context, id string, interval time.Duration) (Job, error) {
	if interval < 0 {
		return Job{}, errInterval
	}
	job, _, err := j.Cancel(ctx, id)
	if err != nil || job.Terminal() {
		return job, err
	}
	return j.poll(ctx, id, job, interval, 0, nil)
}

var errInterval = errors.New("fleet: negative polling interval")

func (j *Jobs) poll(ctx context.Context, id string, last Job, interval time.Duration, after int, visit func(JobEvent) error) (Job, error) {
	if interval < 0 {
		return last, errInterval
	}
	if interval == 0 {
		interval = time.Second
	}
	for {
		if err := ctx.Err(); err != nil {
			return last, err
		}
		job, err := j.Get(ctx, id)
		if err != nil {
			return last, err
		}
		if job.ID != id || job.Version < 1 || job.Status == "" || job.Version < last.Version {
			return last, errors.New("fleet: invalid job snapshot")
		}
		last = job
		if visit != nil {
			after, err = j.deliver(ctx, job, after, visit)
			if err != nil {
				return last, err
			}
			// A newer event arrived between Get and Events. Refresh the
			// snapshot immediately to collect a possible result.
			if after > job.Version {
				continue
			}
		}
		if job.Terminal() {
			return last, nil
		}
		select {
		case <-ctx.Done():
			return last, ctx.Err()
		case <-time.After(interval):
		}
	}
}

// A transition appends exactly one event and increments Version. Fetch
// history only when the snapshot shows new events.
func (j *Jobs) deliver(ctx context.Context, job Job, after int, visit func(JobEvent) error) (int, error) {
	if after > job.Version {
		return after, errors.New("fleet: cursor exceeds job version")
	}
	if after == job.Version {
		return after, nil
	}
	events, err := j.Events(ctx, job.ID, after)
	if err != nil {
		return after, err
	}
	for _, event := range events {
		if err := ctx.Err(); err != nil {
			return after, err
		}
		if event.Seq != after+1 || event.Status == "" || (event.Seq == job.Version && event.Status != job.Status) {
			return after, errors.New("fleet: inconsistent event history")
		}
		if err := visit(event); err != nil {
			return after, err
		}
		after = event.Seq
	}
	if after < job.Version {
		return after, errors.New("fleet: incomplete event history")
	}
	return after, ctx.Err()
}
