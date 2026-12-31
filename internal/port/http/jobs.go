package http

import (
	"errors"
	"io"
	"net/http"
	"strconv"
	"unicode/utf8"

	codec "github.com/luminyra/codec/json"
	appjobs "github.com/luminyra/fleet/internal/application/jobs"
	"github.com/luminyra/fleet/internal/domain/job"
	"github.com/luminyra/trans"
)

// JobsHandler builds the inbound HTTP handler for Fleet's /v1/jobs* control plane.
func JobsHandler(cmds *appjobs.Commands, queries appjobs.Queries) http.Handler {
	h := &jobsHTTP{cmds: cmds, queries: queries}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/jobs", h.create)
	mux.HandleFunc("GET /v1/jobs/{id}", h.get)
	mux.HandleFunc("GET /v1/jobs/{id}/events", h.events)
	mux.HandleFunc("DELETE /v1/jobs/{id}", h.cancel)
	return mux
}

type jobsHTTP struct {
	cmds    *appjobs.Commands
	queries appjobs.Queries
}

func (h *jobsHTTP) authenticate(w http.ResponseWriter, r *http.Request) (job.Grant, bool) {
	w.Header().Set("Cache-Control", "no-store")
	grant, err := h.queries.Authenticate(r.Header.Values("Authorization"))
	if err != nil {
		w.WriteHeader(http.StatusUnauthorized)
		return job.Grant{}, false
	}
	return grant, true
}

func (h *jobsHTTP) create(w http.ResponseWriter, r *http.Request) {
	grant, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	var req struct {
		Key    string `json:"requestKey"`
		Prompt string `json:"prompt"`
		// A pointer tells an empty user, which is a caller's mistake, from none.
		User *string `json:"user"`
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil || !utf8.Valid(raw) || codec.Unmarshal(raw, &req) != nil || req.User != nil && *req.User == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	user := ""
	if req.User != nil {
		user = *req.User
	}
	res, err := h.cmds.CreateJob(r.Context(), appjobs.CreateJobCmd{
		Grant:      grant,
		RequestKey: req.Key,
		Prompt:     req.Prompt,
		User:       user,
	})
	if err != nil {
		writeJobError(w, err)
		return
	}
	status := http.StatusOK
	if res.Created {
		status = http.StatusAccepted
	}
	_ = trans.WriteJSON(w, status, res.Job)
}

func (h *jobsHTTP) get(w http.ResponseWriter, r *http.Request) {
	grant, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	j, err := h.queries.GetJob(r.Context(), grant, r.PathValue("id"))
	if err != nil {
		writeJobError(w, err)
		return
	}
	_ = trans.WriteJSON(w, http.StatusOK, j)
}

func (h *jobsHTTP) events(w http.ResponseWriter, r *http.Request) {
	grant, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	after := 0
	if q := r.URL.Query(); q.Has("after") {
		if len(q["after"]) != 1 {
			after = -1
		} else {
			n, err := strconv.Atoi(q.Get("after"))
			if err != nil || n < 0 {
				after = -1
			} else {
				after = n
			}
		}
	}
	events, err := h.queries.ListJobEvents(r.Context(), grant, r.PathValue("id"), after)
	if err != nil {
		writeJobError(w, err)
		return
	}
	_ = trans.WriteJSON(w, http.StatusOK, struct {
		Events []job.Event `json:"events"`
	}{Events: events})
}

func (h *jobsHTTP) cancel(w http.ResponseWriter, r *http.Request) {
	grant, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	res, err := h.cmds.CancelJob(r.Context(), appjobs.CancelJobCmd{
		Grant: grant,
		ID:    r.PathValue("id"),
	})
	if err != nil {
		writeJobError(w, err)
		return
	}
	status := http.StatusOK
	if res.Cancelling {
		status = http.StatusAccepted
	}
	_ = trans.WriteJSON(w, status, res.Job)
}

func writeJobError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, job.ErrUnauthenticated):
		w.WriteHeader(http.StatusUnauthorized)
	case errors.Is(err, job.ErrInvalidInput):
		w.WriteHeader(http.StatusBadRequest)
	case errors.Is(err, job.ErrNotFound):
		w.WriteHeader(http.StatusNotFound)
	case errors.Is(err, job.ErrConflict):
		w.WriteHeader(http.StatusConflict)
	case errors.Is(err, job.ErrCapacityExceeded):
		w.WriteHeader(http.StatusTooManyRequests)
	default:
		w.WriteHeader(http.StatusServiceUnavailable)
	}
}
