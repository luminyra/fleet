package http

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/luminyra/fleet/internal/domain/agent"
)

func (h *agentsHTTP) registerBatches(mux *http.ServeMux) {
	q := h.opts.Batches
	mux.HandleFunc("GET /api/batches", func(w http.ResponseWriter, r *http.Request) {
		reply(w, 200, map[string]any{"items": q.Batches()})
	})
	mux.HandleFunc("GET /api/batches/{batch}", func(w http.ResponseWriter, r *http.Request) {
		v := r.URL.Query()
		offset, limit := 0, 20
		var err error
		if v.Has("offset") {
			offset, err = strconv.Atoi(v.Get("offset"))
		}
		if err == nil && v.Has("limit") {
			limit, err = strconv.Atoi(v.Get("limit"))
		}
		if err != nil {
			fail(w, 400, "invalid failure page")
			return
		}
		out, err := q.BatchDetails(r.PathValue("batch"), offset, limit)
		batchReply(w, 200, out, err)
	})
	mux.HandleFunc("POST /api/batches/preview", func(w http.ResponseWriter, r *http.Request) {
		var in agent.BatchSelection
		if !decodeStrict(w, r, &in) {
			return
		}
		out, err := q.PreviewBatch(r.Context(), in)
		batchReply(w, 200, out, err)
	})
	mux.HandleFunc("POST /api/batches", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Token string `json:"token"`
		}
		if !decodeStrict(w, r, &in) {
			return
		}
		out, err := q.SubmitBatch(r.Context(), in.Token)
		batchReply(w, 202, out, err)
	})
	mux.HandleFunc("POST /api/batches/{batch}/cancel", func(w http.ResponseWriter, r *http.Request) {
		var in struct{}
		if !decodeStrict(w, r, &in) {
			return
		}
		err := q.CancelBatch(r.Context(), r.PathValue("batch"))
		batchReply(w, 202, struct{}{}, err)
	})
}

func batchReply(w http.ResponseWriter, status int, out any, err error) {
	switch {
	case err == nil:
		reply(w, status, out)
	case errors.Is(err, agent.ErrInvalidInput):
		fail(w, 400, err.Error())
	case errors.Is(err, agent.ErrNotFound):
		fail(w, 404, "batch not found")
	case errors.Is(err, agent.ErrConflict):
		fail(w, 409, "batch changed, preview expired or queue full")
	default:
		fail(w, 503, "batch storage unavailable")
	}
}
