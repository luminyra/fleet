// Package agent defines pure domain models, value objects, invariants, and
// error sentinels for Fleet's agent catalog and control plane.
package agent

import "errors"

var (
	// ErrNotFound reports that the referenced agent does not exist in the catalog.
	ErrNotFound = errors.New("agent not found")
	// ErrConflict reports that an edit or lifecycle action conflicts with the
	// agent's current runtime state or shutdown state.
	ErrConflict = errors.New("action unavailable in current state")
	// ErrMachineAssigned reports that a Berth machine ID is already bound to
	// another agent in the catalog.
	ErrMachineAssigned = errors.New("Berth machine already assigned")
	// ErrCatalogUnavailable reports that the backing catalog store or
	// coordinator health check is unavailable.
	ErrCatalogUnavailable = errors.New("Fleet catalog unavailable")
	// ErrNoWorker reports that no online remote worker matches the agent's
	// placement constraints.
	ErrNoWorker = errors.New("no matching worker available")
	// ErrUnknownAction reports an unsupported agent lifecycle action.
	ErrUnknownAction = errors.New("unknown action")
	// ErrInvalidInput is the base sentinel for caller validation refusals.
	ErrInvalidInput = errors.New("invalid agent input")
	// ErrCrewUnavailable reports that the remote scheduler snapshot failed.
	ErrCrewUnavailable = errors.New("crew snapshot unavailable")
	// ErrTugUnavailable reports that the local tug snapshot is missing or invalid.
	ErrTugUnavailable = errors.New("tug snapshot unavailable")
)

// ValidationError carries a stable, caller-facing validation refusal message.
type ValidationError struct {
	Msg string
}

func (e ValidationError) Error() string { return e.Msg }

func (e ValidationError) Unwrap() error { return ErrInvalidInput }

// IsRefusal classifies caller-side domain refusals for writ.Log so they log at
// info level while infrastructure or dependency failures log at error level.
func IsRefusal(err error) bool {
	return errors.Is(err, ErrNotFound) ||
		errors.Is(err, ErrConflict) ||
		errors.Is(err, ErrMachineAssigned) ||
		errors.Is(err, ErrUnknownAction) ||
		errors.Is(err, ErrInvalidInput)
}
