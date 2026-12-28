// Package job defines pure domain models, invariants, and error sentinels
// for Fleet's one-shot private sandbox job control plane.
package job

import "errors"

var (
	// ErrUnauthenticated reports a missing or unrecognized backend job token.
	ErrUnauthenticated = errors.New("job authentication required")
	// ErrInvalidInput reports a malformed job request or invalid event cursor.
	ErrInvalidInput = errors.New("invalid job input")
	// ErrNotFound reports a missing job ID or one outside the caller's scope.
	ErrNotFound = errors.New("job not found")
	// ErrConflict reports a reused requestKey whose input fingerprint differs.
	ErrConflict = errors.New("job request conflict")
	// ErrCapacityExceeded reports that global or scope concurrency is full.
	ErrCapacityExceeded = errors.New("job capacity exceeded")
	// ErrUnavailable reports that the job runtime or record store is unavailable.
	ErrUnavailable = errors.New("job service unavailable")
)

// IsRefusal classifies caller-side domain refusals for writ.Log so they log at
// info level while storage or runtime failures log at error level.
func IsRefusal(err error) bool {
	return errors.Is(err, ErrUnauthenticated) ||
		errors.Is(err, ErrInvalidInput) ||
		errors.Is(err, ErrNotFound) ||
		errors.Is(err, ErrConflict) ||
		errors.Is(err, ErrCapacityExceeded)
}
