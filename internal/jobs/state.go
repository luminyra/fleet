package jobs

import (
	domjob "github.com/luminyra/fleet/internal/domain/job"
)

type (
	grant  = domjob.Grant
	job    = domjob.Job
	event  = domjob.Event
	record = domjob.Record
)

func (s *Service) read(id string) (record, error) {
	rec, err := s.store.Read(id)
	if err != nil {
		return rec, err
	}
	// An interrupted owner might have completed work before losing its
	// receipt. Reconcile lazily on the first read; never launch a second job.
	if domjob.IsActiveStatus(rec.Job.Status) && s.active[id] == nil {
		err = s.save(&rec, domjob.StatusUnknown)
	}
	return rec, err
}

// Publish each transition atomically and sync the directory before
// launching an executor or acknowledging a change to the caller.
func (s *Service) save(rec *record, status string) error {
	return s.store.Save(rec, status)
}
