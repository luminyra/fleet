package api_test

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/codec/json"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/domain/agent"
)

func TestBatches(t *testing.T) {
	t.Parallel()
	s, h := fixture(t, func(string, core.Config, func(core.Event)) (core.Process, error) { return nil, agent.ErrNoWorker })
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/batches", nil))
	if w.Code != 401 {
		t.Fatal(w)
	}
	call(t, h, "POST", "agents", config("alpha", s.Root, s.Models[0]), 201)
	for _, body := range []string{`{}`, `{"action":"start","ids":[]}`, `{"action":"start","all":true,"ids":[]}`, `{"action":"delete","all":true}`, `{"retryOf":"id","all":true}`} {
		call(t, h, "POST", "batches/preview", body, 400)
	}
	var p agent.BatchPreview
	if err := json.Unmarshal([]byte(call(t, h, "POST", "batches/preview", `{"action":"start","all":true,"q":"alpha","status":"stopped"}`, 200)), &p); err != nil || p.Total != 1 {
		t.Fatal(p, err)
	}
	body := `{"token":"` + p.Token + `"}`
	var b agent.Batch
	if err := json.Unmarshal([]byte(call(t, h, "POST", "batches", body, 202)), &b); err != nil {
		t.Fatal(err)
	}
	call(t, h, "POST", "batches", body, 409)
	for range 200 {
		if strings.Contains(call(t, h, "GET", "batches", "", 200), "completed") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	path := "batches/" + b.ID
	call(t, h, "GET", path+"?offset=-1", "", 400)
	call(t, h, "GET", path+"?limit=no", "", 400)
	call(t, h, "POST", path+"/cancel", "{}", 409)
	for path, want := range map[string]string{path: "no_worker", "info": `"batches":true`, "audit?action=batch.start": `"batchId":"` + b.ID + `"`} {
		if got := call(t, h, "GET", path, "", 200); !strings.Contains(got, want) {
			t.Fatal(path, got)
		}
	}
}
