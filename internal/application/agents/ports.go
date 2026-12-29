// Package agents implements the application layer (CQS) for Fleet's agent
// catalog and lifecycle control plane. Writes are typed writ.Command handlers
// wrapped with shared middleware (writ.Log, writ.Validate); reads are direct
// methods on Queries.
package agents

import (
	"context"

	"github.com/luminyra/fleet/internal/domain/agent"
)

// BatchQueue schedules bounded, operator-confirmed supervisor commands.
type BatchQueue interface {
	PreviewBatch(context.Context, agent.BatchSelection) (agent.BatchPreview, error)
	SubmitBatch(context.Context, string) (agent.Batch, error)
	CancelBatch(context.Context, string) error
	Batches() []agent.Batch
	BatchDetails(string, int, int) (agent.BatchRecord, error)
}

// CatalogStore is the outbound persistence and action-audit port for the
// agent catalog (implemented by PostgreSQL+Wake or local file adapters).
type CatalogStore interface {
	Load(ctx context.Context, dataDir string) (agent.Definitions, error)
	Save(ctx context.Context, id string, cfg *agent.Config, exists bool) error
	Healthy(ctx context.Context) bool
	RecordAction(ctx context.Context, id, action string, result error)
}

// Supervisor is the outbound runtime port bridging Fleet's live agent
// supervisor to control-plane commands and queries.
type Supervisor interface {
	List() []agent.Agent
	Page(req agent.PageRequest) agent.Page
	Get(id string) (agent.Agent, error)
	Create(ctx context.Context, cfg agent.Config) (agent.Agent, error)
	Update(ctx context.Context, id string, cfg agent.Config) (agent.Agent, error)
	Delete(ctx context.Context, id string) error
	Action(ctx context.Context, id, action, text string) error
}

// Policy provides the coordinator's live placement allowlists and workspace
// resolution rules.
type Policy interface {
	Storage() string
	Root() string
	Models() []string
	Templates() []string
	Nodes() ([]agent.Node, bool)
	ResolveLocalDir(path string) (string, error)
}

// SchedulerReader provides read-only views of the remote coordinator's Crew
// and Tide state.
type SchedulerReader interface {
	Crew(ctx context.Context) (agent.CrewSnapshot, error)
	Tide() agent.TideSnapshot
}

// TugReader provides read-only access to the local `tug ps -json` snapshot.
type TugReader interface {
	Enabled() bool
	Snapshot() (agent.TugSnapshot, error)
}
