package agent

import "time"

// AuditQuery lists Fleet operations on agents, newest first. Each nonempty
// filter must match; cursors are only valid with the filters that issued them.
type AuditQuery struct {
	AgentID, ActorID, Action, Outcome, Cursor string
	Limit                                     int
}

// AuditEntry exposes only operation metadata, independent of any optional
// details or client information attached to the underlying Wake event.
type AuditEntry struct {
	BatchID   string    `json:"batchId,omitempty"`
	NodeID    string    `json:"nodeId,omitempty"`
	ID        string    `json:"id"`
	At        time.Time `json:"at"`
	ActorID   string    `json:"actorId"`
	ActorKind string    `json:"actorKind"`
	Action    string    `json:"action"`
	AgentID   string    `json:"agentId"`
	Outcome   string    `json:"outcome"`
}

// AuditPage describes records available from the current Fleet storage mode.
type AuditPage struct {
	Storage    string       `json:"storage"`
	Items      []AuditEntry `json:"items"`
	NextCursor string       `json:"nextCursor,omitempty"`
}
