package http

import (
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strconv"

	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/fleet/internal/domain/task"
)

// Reject ambiguous or unsupported filters instead of accidentally returning the full feed.
func historyFilters(r *http.Request, allowed ...string) (url.Values, int, bool) {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, 0, false
	}
	for k, v := range values {
		if len(v) != 1 || (k != "cursor" && k != "limit" && !slices.Contains(allowed, k)) {
			return nil, 0, false
		}
	}
	limit := 20
	if values.Has("limit") {
		limit, err = strconv.Atoi(values.Get("limit"))
		if err != nil || limit < 1 || limit > 100 {
			return nil, 0, false
		}
	}
	return values, limit, true
}

func (h *agentsHTTP) tasks(w http.ResponseWriter, r *http.Request) {
	p, limit, ok := historyFilters(r, "agent", "status")
	if !ok {
		fail(w, http.StatusBadRequest, "invalid task history filters")
		return
	}
	page, err := h.queries.Tasks(r.Context(), task.Query{Agent: p.Get("agent"), Status: p.Get("status"), Cursor: p.Get("cursor"), Limit: limit})
	if err != nil {
		if errors.Is(err, task.ErrInvalidQuery) {
			fail(w, http.StatusBadRequest, "invalid task history filters or cursor")
		} else {
			fail(w, http.StatusServiceUnavailable, "task history unavailable")
		}
		return
	}
	reply(w, http.StatusOK, page)
}

func (h *agentsHTTP) auditHistory(w http.ResponseWriter, r *http.Request) {
	p, limit, ok := historyFilters(r, "agent", "actor", "action", "outcome")
	if !ok {
		fail(w, http.StatusBadRequest, "invalid audit filters")
		return
	}
	page, err := h.queries.Audit(r.Context(), agent.AuditQuery{AgentID: p.Get("agent"), ActorID: p.Get("actor"), Action: p.Get("action"), Outcome: p.Get("outcome"), Cursor: p.Get("cursor"), Limit: limit})
	if err != nil {
		if errors.Is(err, agent.ErrInvalidInput) {
			fail(w, http.StatusBadRequest, "invalid audit filters or cursor")
		} else {
			fail(w, http.StatusServiceUnavailable, "audit history unavailable")
		}
		return
	}
	reply(w, http.StatusOK, page)
}
