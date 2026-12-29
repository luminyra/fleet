package cluster

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/crew"
	"github.com/luminyra/fleet/internal/core"
)

func TestIdlePollEmptyResponse(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer s.Close()
	w := &crew.Worker{URL: s.URL, Header: make(http.Header)}
	cmd, err := exchange(t.Context(), w, s.Client(), report{Idle: true, LongPoll: true})
	if err != nil || cmd != (instruction{}) {
		t.Fatalf("empty poll returned %+v, %v", cmd, err)
	}
	if _, err := exchange(t.Context(), w, s.Client(), report{}); !errors.Is(err, errLost) {
		t.Fatalf("unexpected empty response accepted for active job: %v", err)
	}
}

func TestIdlePoll(t *testing.T) {
	for _, tc := range []struct {
		name     string
		long     bool
		code     int
		min, max time.Duration
	}{
		{"legacy", false, http.StatusOK, 3 * time.Second, 3 * time.Second},
		{"extended", true, http.StatusNoContent, 7 * time.Second, 8 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h, err := New(map[string]string{"east": strings.Repeat("A", 32)})
				if err != nil {
					t.Fatal(err)
				}
				defer h.Close()
				o, err := h.crew.Open(t.Context(), "east", crew.Open{Info: []byte(`{"capacity":1,"models":["demo"]}`)})
				if err != nil {
					t.Fatal(err)
				}
				p, err := h.reserve("a", core.Config{Node: "east", Model: "demo"}, nil)
				if err != nil {
					t.Fatal(err)
				}
				b, err := h.crew.Poll(t.Context(), o.Session, 1, 0)
				if err != nil || len(b.Commands) != 1 {
					t.Fatal("poll", err)
				}
				ref := crew.Ref{Kind: kind, ID: p.id, Delivery: b.Commands[0].Delivery}
				if _, err := h.crew.Ack(t.Context(), o.Session, ref); err != nil {
					t.Fatal(err)
				}
				body, err := json.Marshal(report{ID: p.id, Delivery: ref.Delivery, PID: 1, Idle: true, LongPoll: tc.long})
				if err != nil {
					t.Fatal(err)
				}
				r := httptest.NewRequest("POST", "/v1/exchange", bytes.NewReader(body))
				w := httptest.NewRecorder()
				start := time.Now()
				h.exchange(w, r, "east")
				if d := time.Since(start); d < tc.min || d > tc.max || w.Code != tc.code {
					t.Fatalf("poll took %v, status %d", d, w.Code)
				}
			})
		})
	}
}

func TestExchangeSingleReport(t *testing.T) {
	const report = `{"PID":1,"future":true}`
	limit := report + strings.Repeat(" ", (2<<20)-len(report))
	h := &Hub{}
	for name, tt := range map[string]struct {
		body string
		want int
	}{
		"unknown worker": {report, 404},
		"at limit":       {limit, 404},
		"too large":      {limit + " ", 400},
		"second value":   {report + " {}", 400},
		"trailing junk":  {report + "!", 400},
	} {
		r := httptest.NewRequestWithContext(t.Context(), "POST", "/", strings.NewReader(tt.body))
		w := httptest.NewRecorder()
		h.exchange(w, r, "east")
		if w.Code != tt.want {
			t.Errorf("%s: got %d, want %d", name, w.Code, tt.want)
		}
	}
}
