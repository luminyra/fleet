package agent

import "time"

const BatchHistory = 20

type BatchSelection struct {
	Action       string   `json:"action"`
	All          bool     `json:"all,omitempty"`
	IDs          []string `json:"ids,omitempty"`
	Query        string   `json:"q,omitempty"`
	Status       string   `json:"status,omitempty"`
	AssignedNode string   `json:"assignedNode,omitempty"`
	RetryOf      string   `json:"retryOf,omitempty"`
}

type BatchPreview struct {
	Token     string    `json:"token"`
	Total     int       `json:"total"`
	Action    string    `json:"action"`
	ExpiresAt time.Time `json:"expiresAt"`
}

type Batch struct {
	ID           string    `json:"id"`
	Action       string    `json:"action"`
	AssignedNode string    `json:"assignedNode,omitempty"`
	RetryOf      string    `json:"retryOf,omitempty"`
	CreatedAt    time.Time `json:"createdAt"`
	Status       string    `json:"status"`
	Total        int       `json:"total"`
	Running      int       `json:"running"`
	Succeeded    int       `json:"succeeded"`
	Failed       int       `json:"failed"`
}

type BatchFailure struct {
	AgentID string `json:"agentId"`
	Code    string `json:"code"`
}

type BatchRecord struct {
	Batch    Batch          `json:"batch"`
	Failures []BatchFailure `json:"failures"`
	// Skipped lists the agents that a canceled or interrupted batch never
	// reached.
	Skipped []string `json:"skipped,omitempty"`
}

// BatchTarget is an agent of a confirmed batch. Config is the Fingerprint of
// the definition that the operator saw.
type BatchTarget struct{ AgentID, Config string }

// BatchResult is the outcome for one target. An empty Code is success.
type BatchResult = BatchFailure

func (b Batch) Active() bool {
	return b.Status == "queued" || b.Status == "running" || b.Status == "canceling"
}
