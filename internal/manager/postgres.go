package manager

import (
	"github.com/luminyra/fleet/internal/adapter/persistence"
	"github.com/luminyra/fleet/internal/domain/agent"
)

// Coordinator shares Fleet's database and its single-owner health check.
type Coordinator = persistence.Coordinator

// ErrCatalogUnavailable reports that the backing PostgreSQL catalog or
// coordinator health check is unavailable.
var ErrCatalogUnavailable = agent.ErrCatalogUnavailable
