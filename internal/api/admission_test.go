package api_test

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luminyra/fleet/internal/cluster"
)

func TestWorkerControl(t *testing.T) {
	t.Parallel()
	s, h := fixture(t, nil)
	hub, err := cluster.New(map[string]string{"a": strings.Repeat("A", 32)})
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	s.Nodes, s.SetAdmission = hub.Nodes, hub.SetAdmission
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/api/nodes/a/pause", strings.NewReader("{}")))
	if w.Code != 401 || hub.Nodes()[0].Admission.Paused {
		t.Fatal(w)
	}
	call(t, h, "POST", "nodes/a/unknown", "{}", 404)
	call(t, h, "POST", "nodes/b/pause", "{}", 400)
	call(t, h, "POST", "nodes/a/limit", `{"limit":1025}`, 400)
	call(t, h, "POST", "nodes/a/limit", `{"limit":1}`, 400)
	call(t, h, "POST", "nodes/a/pause", "{}", 204)
	for path, field := range map[string]string{"info": `"paused":true`, "audit?action=node.pause": `"nodeId":"a"`, "audit?action=node.limit": `"outcome":"failed"`, "audit?agent=a": `"items":[]`, "agents?assignedNode=a": `"assignedNode":"a"`} {
		if got := call(t, h, "GET", path, "", 200); !strings.Contains(got, field) {
			t.Fatal(path, got)
		}
	}
	metrics := call(t, h, "GET", "metrics", "", 200)
	for _, want := range []string{`fleet_node_paused{node="a"} 1`, `fleet_node_available{node="a"} 0`, `fleet_node_start_failures_total{node="a"} 0`, `fleet_node_start_timeouts_total{node="a"} 0`} {
		if !strings.Contains(metrics, want) {
			t.Errorf("missing %q in %s", want, metrics)
		}
	}
	call(t, h, "POST", "nodes/a/resume", "{}", 204)
	if hub.Nodes()[0].Admission.Paused {
		t.Fatal("resume did not apply")
	}
}
