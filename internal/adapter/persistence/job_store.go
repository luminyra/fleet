package persistence

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/luminyra/fleet/internal/domain/job"
)

// JobStore persists one-shot job records as atomic, fsynced JSON files inside
// Fleet's private jobs directory.
type JobStore struct {
	dir string
}

// NewJobStore returns a JobStore rooted at dir.
func NewJobStore(dir string) *JobStore {
	return &JobStore{dir: dir}
}

// Dir returns the storage directory path.
func (s *JobStore) Dir() string {
	return s.dir
}

// Read loads and validates the persisted record for id.
func (s *JobStore) Read(id string) (job.Record, error) {
	var rec job.Record
	data, err := os.ReadFile(filepath.Join(s.dir, id+".json"))
	if err != nil {
		return rec, err
	}
	if json.Unmarshal(data, &rec) != nil {
		return rec, errors.New("invalid job history")
	}
	if err := rec.Validate(id); err != nil {
		return rec, err
	}
	return rec, nil
}

// Save advances rec to status and atomically publishes it to disk, syncing both
// the record file and its parent directory.
func (s *JobStore) Save(rec *job.Record, status string) error {
	rec.Transition(status, time.Now())
	file, err := os.CreateTemp(s.dir, ".change-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if err = json.NewEncoder(file).Encode(rec); err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	if err != nil {
		return err
	}
	if err = os.Rename(file.Name(), filepath.Join(s.dir, rec.Job.ID+".json")); err != nil {
		return err
	}
	dir, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
