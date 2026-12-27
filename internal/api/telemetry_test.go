package api_test

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/obs/telemetry"
)

func TestProtectedTelemetry(t *testing.T) {
	t.Parallel()
	s, _ := fixture(t, nil)
	ins, err := telemetry.Setup(t.Context(), telemetry.Config{Prometheus: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := ins.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	s.Telemetry = ins.PrometheusHandler()
	h := ins.HTTP(s.Handler())
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/telemetry", nil))
	if w.Code != 401 || strings.Contains(w.Body.String(), "target_info") {
		t.Fatal("unprotected service metrics")
	}
	call(t, h, "GET", "info", "", 200)
	data := call(t, h, "GET", "telemetry", "", 200)
	if !strings.Contains(data, "http_server_request_duration") || strings.Contains(data, s.Token) {
		t.Fatal("missing HTTP metrics or credential leaked")
	}
}
