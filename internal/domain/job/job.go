package job

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	StatusStarting        = "starting"
	StatusRunning         = "running"
	StatusCancelRequested = "cancel_requested"
	StatusSucceeded       = "succeeded"
	StatusFailed          = "failed"
	StatusCancelled       = "cancelled"
	StatusUnknown         = "unknown"

	MaxPromptBytes = 16 << 10
)

var (
	validIDPattern         = regexp.MustCompile("^[0-9a-f]{64}$")
	validIdentifierPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`)
	validTokenPattern      = regexp.MustCompile(`^[A-Za-z0-9._~+/-]{32,256}={0,2}$`)
)

// Grant defines the operator-configured scope and execution limits bound to a
// backend job token.
type Grant struct {
	App           string `json:"app"`
	Subject       string `json:"subject"`
	Token         string `json:"token"`
	Model         string `json:"model"`
	Template      string `json:"template"`
	MaxConcurrent int    `json:"maxConcurrent,omitempty"`
}

// Scope returns the composite isolation key for a caller's application and subject.
func (g Grant) Scope() string { return g.App + "\x00" + g.Subject }

// JobID deterministically derives the job identifier from scope and requestKey.
func (g Grant) JobID(requestKey string) string {
	return fmt.Sprintf("%x", Digest(g.Scope()+"\x00"+requestKey))
}

// Fingerprint binds the idempotency key to the effective model, template,
// prompt and, when the request names one, user. A prompt holds no NUL, so the
// two forms never collide.
func (g Grant) Fingerprint(prompt, user string) string {
	value := g.Template + "\x00" + g.Model + "\x00" + prompt
	if user != "" {
		value += "\x00" + user
	}
	return fmt.Sprintf("%x", Digest(value))
}

// Job is the public representation of a one-shot job.
type Job struct {
	ID      string `json:"id"`
	Status  string `json:"status"`
	Version int    `json:"version"`
	Result  string `json:"result,omitempty"`
	Input   int64  `json:"input,omitempty"`
	Output  int64  `json:"output,omitempty"`
}

// Event records a single public status transition in a job's timeline.
type Event struct {
	Seq    int       `json:"seq"`
	Status string    `json:"status"`
	At     time.Time `json:"at"`
}

// Record is the persisted job state and transition history. Prompts,
// credentials, tool inputs, and process metadata never enter Record.
type Record struct {
	App, Subject, Fingerprint string
	Job                       Job
	Events                    []Event
}

// OwnedBy reports whether rec belongs to the given application and subject.
func (rec Record) OwnedBy(app, subject string) bool {
	return rec.App == app && rec.Subject == subject
}

// Validate verifies persisted record integrity invariants.
func (rec Record) Validate(expectedID string) error {
	if rec.Job.ID != expectedID || rec.Job.Version < 1 ||
		rec.Job.Version != len(rec.Events) ||
		rec.Events[rec.Job.Version-1].Status != rec.Job.Status {
		return errors.New("invalid job history")
	}
	if !IsActiveStatus(rec.Job.Status) && !IsTerminalStatus(rec.Job.Status) {
		return errors.New("invalid job status")
	}
	return nil
}

// Transition advances the job's status and appends a monotonically sequenced event.
func (rec *Record) Transition(status string, at time.Time) {
	rec.Job.Status = status
	rec.Job.Version++
	rec.Events = append(rec.Events, Event{Seq: rec.Job.Version, Status: status, At: at.UTC()})
}

// SliceEvents validates the event cursor and returns events strictly after cursor.
func (rec Record) SliceEvents(after int) ([]Event, error) {
	if after < 0 || after > len(rec.Events) {
		return nil, ErrInvalidInput
	}
	out := make([]Event, len(rec.Events)-after)
	copy(out, rec.Events[after:])
	return out, nil
}

// IsActiveStatus reports whether status represents an in-flight job.
func IsActiveStatus(status string) bool {
	switch status {
	case StatusStarting, StatusRunning, StatusCancelRequested:
		return true
	default:
		return false
	}
}

// IsTerminalStatus reports whether status represents a completed or uncertain
// terminal job state.
func IsTerminalStatus(status string) bool {
	switch status {
	case StatusSucceeded, StatusFailed, StatusCancelled, StatusUnknown:
		return true
	default:
		return false
	}
}

// Digest returns the SHA-256 hash of value.
func Digest(value string) [32]byte { return sha256.Sum256([]byte(value)) }

// ValidID reports whether id is a 64-character lowercase hex job identifier.
func ValidID(id string) bool { return validIDPattern.MatchString(id) }

// ValidIdentifier reports whether s is a valid app, subject, request key or user.
func ValidIdentifier(s string) bool { return validIdentifierPattern.MatchString(s) }

// ValidToken reports whether s meets the backend job bearer token format.
func ValidToken(s string) bool { return validTokenPattern.MatchString(s) }

// ValidateRequest validates the caller-supplied requestKey and prompt, and
// the user when there is one.
func ValidateRequest(requestKey, prompt, user string) error {
	if !ValidIdentifier(requestKey) || user != "" && !ValidIdentifier(user) ||
		!utf8.ValidString(prompt) ||
		strings.TrimSpace(prompt) == "" ||
		len(prompt) > MaxPromptBytes ||
		strings.ContainsRune(prompt, 0) {
		return ErrInvalidInput
	}
	return nil
}
