package jobs

import (
	"context"
	"strings"

	"github.com/luminyra/fleet/internal/domain/job"
)

// Queries provides direct, lightweight read-only operations against the job
// engine. Reads are intentionally not wrapped in writ.Query.
type Queries struct {
	Engine Engine
}

// Authenticate validates a single Bearer Authorization header and returns its grant.
func (q Queries) Authenticate(authHeaders []string) (job.Grant, error) {
	if len(authHeaders) != 1 || q.Engine == nil {
		return job.Grant{}, job.ErrUnauthenticated
	}
	token, ok := strings.CutPrefix(authHeaders[0], "Bearer ")
	if !ok {
		return job.Grant{}, job.ErrUnauthenticated
	}
	return q.Engine.Authenticate(token)
}

// GetJob returns the current state of one job owned by grant.
func (q Queries) GetJob(ctx context.Context, grant job.Grant, id string) (job.Job, error) {
	if !job.ValidID(id) {
		return job.Job{}, job.ErrNotFound
	}
	return q.Engine.Get(ctx, grant, id)
}

// ListJobEvents returns status transitions strictly after the given cursor.
func (q Queries) ListJobEvents(ctx context.Context, grant job.Grant, id string, after int) ([]job.Event, error) {
	if !job.ValidID(id) {
		return nil, job.ErrNotFound
	}
	return q.Engine.ListEvents(ctx, grant, id, after)
}
