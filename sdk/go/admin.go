package fleet

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
)

// Admin controls an entire Fleet instance, including conversations and placement.
type Admin struct{ c *client }

// NewAdmin accepts a local administrator token or a Ward fleet_admin user token.
// A nil HTTP client selects a 30s timeout. Redirects are always disabled.
func NewAdmin(baseURL, token string, httpClient *http.Client) (*Admin, error) {
	c, err := newClient(baseURL, token, httpClient)
	if err != nil {
		return nil, err
	}
	return &Admin{c}, nil
}

// Info returns storage, placement capabilities, node state and enabled features.
func (a *Admin) Info(ctx context.Context) (Info, error) {
	return get[Info](ctx, a.c, nil, "api", "info")
}

// Crew returns executor and command metadata.
func (a *Admin) Crew(ctx context.Context) (CrewSnapshot, error) {
	return get[CrewSnapshot](ctx, a.c, nil, "api", "crew")
}

// Tide returns recent lease transitions.
func (a *Admin) Tide(ctx context.Context) (TideSnapshot, error) {
	return get[TideSnapshot](ctx, a.c, nil, "api", "tide")
}

// Tug reads the optional service snapshot.
func (a *Admin) Tug(ctx context.Context) (TugSnapshot, error) {
	return get[TugSnapshot](ctx, a.c, nil, "api", "tug")
}

// Metrics returns Prometheus exposition text for Fleet resources.
func (a *Admin) Metrics(ctx context.Context) (string, error) {
	return get[string](ctx, a.c, nil, "api", "metrics")
}

// Telemetry returns optional runtime telemetry in Prometheus format.
func (a *Admin) Telemetry(ctx context.Context) (string, error) {
	return get[string](ctx, a.c, nil, "api", "telemetry")
}

func pageQuery(limit int, values url.Values) url.Values {
	for k := range values {
		if values.Get(k) == "" {
			values.Del(k)
		}
	}
	if limit != 0 {
		values.Set("limit", strconv.Itoa(limit))
	}
	return values
}

// ListAgents always requests a page. The zero query starts at offset zero.
func (a *Admin) ListAgents(ctx context.Context, q AgentQuery) (AgentPage, error) {
	query := pageQuery(q.Limit, url.Values{
		"offset": {strconv.Itoa(q.Offset)}, "q": {q.Query},
		"status": {q.Status}, "assignedNode": {q.AssignedNode},
	})
	return get[AgentPage](ctx, a.c, query, "api", "agents")
}

// AllAgents requests the unpaginated catalog. Prefer ListAgents for large instances.
func (a *Admin) AllAgents(ctx context.Context) ([]Agent, error) {
	return get[[]Agent](ctx, a.c, nil, "api", "agents")
}

// GetAgent includes conversation events and samples when available.
func (a *Admin) GetAgent(ctx context.Context, id string) (Agent, error) {
	return get[Agent](ctx, a.c, nil, "api", "agents", id)
}

// CreateAgent registers a stopped agent.
func (a *Admin) CreateAgent(ctx context.Context, config Config) (Agent, error) {
	var agent Agent
	err := a.c.do(ctx, http.MethodPost, []string{"api", "agents"}, nil, config, &agent, http.StatusCreated, nil)
	return agent, err
}

// UpdateAgent replaces a stopped agent's full configuration.
func (a *Admin) UpdateAgent(ctx context.Context, id string, config Config) (Agent, error) {
	var agent Agent
	err := a.c.do(ctx, http.MethodPut, []string{"api", "agents", id}, nil, config, &agent, http.StatusOK, nil)
	return agent, err
}

// DeleteAgent removes a stopped agent.
func (a *Admin) DeleteAgent(ctx context.Context, id string) error {
	return a.c.do(ctx, http.MethodDelete, []string{"api", "agents", id}, nil, nil, nil, http.StatusNoContent, nil)
}

func (a *Admin) action(ctx context.Context, resource, id, action string, body any) error {
	return a.c.do(ctx, http.MethodPost, []string{"api", resource, id, action}, nil, body, nil, http.StatusNoContent, nil)
}

// StartAgent requests an agent process.
func (a *Admin) StartAgent(ctx context.Context, id string) error {
	return a.action(ctx, "agents", id, "start", nil)
}

// StopAgent stops the process and requests release of its sandbox.
func (a *Admin) StopAgent(ctx context.Context, id string) error {
	return a.action(ctx, "agents", id, "stop", nil)
}

// RestartAgent replaces the process and any attached sandbox.
func (a *Admin) RestartAgent(ctx context.Context, id string) error {
	return a.action(ctx, "agents", id, "restart", nil)
}

// AbortAgent interrupts the current prompt while retaining the process.
func (a *Admin) AbortAgent(ctx context.Context, id string) error {
	return a.action(ctx, "agents", id, "abort", nil)
}

// SubmitPrompt sends text to a running agent. Read GetAgent for output.
func (a *Admin) SubmitPrompt(ctx context.Context, id, text string) error {
	return a.action(ctx, "agents", id, "prompt", map[string]string{"text": text})
}

// PauseNode prevents new placements without stopping existing agents.
func (a *Admin) PauseNode(ctx context.Context, node string) error {
	return a.action(ctx, "nodes", node, "pause", struct{}{})
}

// ResumeNode allows new placements subject to the existing capacity limit.
func (a *Admin) ResumeNode(ctx context.Context, node string) error {
	return a.action(ctx, "nodes", node, "resume", struct{}{})
}

// LimitNode limits new placements to the given positive capacity.
func (a *Admin) LimitNode(ctx context.Context, node string, limit int) error {
	return a.action(ctx, "nodes", node, "limit", map[string]int{"limit": limit})
}

// ResetNodeLimit restores registered capacity without changing pause state.
func (a *Admin) ResetNodeLimit(ctx context.Context, node string) error {
	return a.action(ctx, "nodes", node, "reset", struct{}{})
}

// ListTasks returns prompt metadata for the requested cursor.
func (a *Admin) ListTasks(ctx context.Context, q TaskQuery) (TaskPage, error) {
	query := pageQuery(q.Limit, url.Values{"agent": {q.Agent}, "status": {q.Status}, "cursor": {q.Cursor}})
	return get[TaskPage](ctx, a.c, query, "api", "tasks")
}

// ListAudit returns operation metadata for the requested cursor.
func (a *Admin) ListAudit(ctx context.Context, q AuditQuery) (AuditPage, error) {
	query := pageQuery(q.Limit, url.Values{
		"agent": {q.AgentID}, "actor": {q.ActorID}, "action": {q.Action},
		"outcome": {q.Outcome}, "cursor": {q.Cursor},
	})
	return get[AuditPage](ctx, a.c, query, "api", "audit")
}

// PreviewBatch freezes the selected targets for operator confirmation.
func (a *Admin) PreviewBatch(ctx context.Context, selection BatchSelection) (BatchPreview, error) {
	var preview BatchPreview
	err := a.c.do(ctx, http.MethodPost, []string{"api", "batches", "preview"}, nil, selection, &preview, http.StatusOK, nil)
	return preview, err
}

// SubmitBatch consumes a single-use preview token from the same operator.
func (a *Admin) SubmitBatch(ctx context.Context, token string) (Batch, error) {
	var batch Batch
	err := a.c.do(ctx, http.MethodPost, []string{"api", "batches"}, nil, map[string]string{"token": token}, &batch, http.StatusAccepted, nil)
	return batch, err
}

// ListBatches returns recent batches.
func (a *Admin) ListBatches(ctx context.Context) ([]Batch, error) {
	out, err := get[struct{ Items []Batch }](ctx, a.c, nil, "api", "batches")
	return out.Items, err
}

// GetBatch includes a page of failures. A zero limit uses Fleet's default.
func (a *Admin) GetBatch(ctx context.Context, id string, offset, limit int) (BatchRecord, error) {
	query := pageQuery(limit, url.Values{"offset": {strconv.Itoa(offset)}})
	return get[BatchRecord](ctx, a.c, query, "api", "batches", id)
}

// CancelBatch stops further dispatch. In-flight operations continue.
func (a *Admin) CancelBatch(ctx context.Context, id string) error {
	return a.c.do(ctx, http.MethodPost, []string{"api", "batches", id, "cancel"}, nil, struct{}{}, &struct{}{}, http.StatusAccepted, nil)
}
