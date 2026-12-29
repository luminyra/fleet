// Package migrations owns Fleet's schema. Wake, Crew and Tide manage their own tables.
package migrations

import (
	"context"
	"embed"
	"time"

	"github.com/luminyra/cask"
)

//go:embed *_common.sql
var local embed.FS

//go:embed *.sql
var postgres embed.FS

// Apply uses a single migration history for all stores on a coordinator.
func Apply(ctx context.Context, db *cask.DB) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if db.Dialect().Is(cask.SQLite) {
		return db.Migrate(ctx, local)
	}
	return db.Migrate(ctx, postgres)
}
