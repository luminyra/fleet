// Package jobs implements the application layer (CQS) for Fleet's private
// one-shot sandbox job control plane. Writes are typed writ.Command handlers
// wrapped with shared middleware (writ.Log, writ.Validate); reads are direct
// methods on Queries.
package jobs

import (
	"context"

	"github.com/luminyra/fleet/internal/domain/job"
)

// Engine is the outbound runtime and persistence port for one-shot jobs.
type Engine interface {
	Authenticate(bearerToken string) (job.Grant, error)
	Submit(ctx context.Context, grant job.Grant, requestKey, prompt, user string) (job.Job, bool, error)
	Cancel(ctx context.Context, grant job.Grant, id string) (job.Job, bool, error)
	Get(ctx context.Context, grant job.Grant, id string) (job.Job, error)
	ListEvents(ctx context.Context, grant job.Grant, id string, after int) ([]job.Event, error)
}
