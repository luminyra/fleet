//go:build integration

package api_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/runner"
)

// TestKeel exercises the real RPC binary with an isolated model endpoint.
func TestKeel(t *testing.T) {
	var calls atomic.Int32
	pending := make(chan struct{})
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		if calls.Add(1) == 2 {
			close(pending)
			select {
			case <-r.Context().Done():
			case <-time.After(8 * time.Second):
			}
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, line := range []string{
			`{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"test","content":[],"usage":{"input_tokens":20,"output_tokens":0}}}`,
			`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
			`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"fleet-ok"}}`,
			`{"type":"content_block_stop","index":0}`,
			`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}`,
			`{"type":"message_stop"}`,
		} {
			var e struct{ Type string }
			json.Unmarshal([]byte(line), &e)
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", e.Type, line)
		}
	}))
	defer model.Close()
	t.Setenv("ANTHROPIC_API_KEY", "dummy-only")
	t.Setenv("ANTHROPIC_BASE_URL", model.URL)
	for _, k := range []string{"OPENAI_API_KEY", "MOONSHOT_API_KEY", "GEMINI_API_KEY", "DEEPSEEK_API_KEY"} {
		t.Setenv(k, "")
	}
	s, h := fixture(t, runner.New(os.Getenv("KEEL_BIN"), t.TempDir()))
	var a core.Agent
	body := call(t, h, "POST", "agents", config("review", s.Root, s.Models[0]), 201)
	if err := json.Unmarshal([]byte(body), &a); err != nil {
		t.Fatal(err)
	}
	path := "agents/" + a.ID
	await := func(status, event string) core.Agent {
		t.Helper()
		for end := time.Now().Add(12 * time.Second); time.Now().Before(end); time.Sleep(40 * time.Millisecond) {
			a = core.Agent{}
			body = call(t, h, "GET", path, "", 200)
			if err := json.Unmarshal([]byte(body), &a); err != nil {
				t.Fatal(err)
			}
			if a.Status == "failed" {
				break
			}
			if a.Status == status && strings.Contains(body, event) {
				return a
			}
		}
		t.Fatalf("expected %s %s, got %s", status, event, body)
		return a
	}
	call(t, h, "POST", path+"/start", "", 204)
	first := await("running", `"rss"`)
	if first.PID <= 0 || first.Session == "" || first.Samples[0].RSS <= 0 {
		t.Fatal(first)
	}
	if !strings.Contains(call(t, h, "GET", "metrics", "", 200), "fleet_agent_rss_bytes") {
		t.Fatal("missing metrics")
	}
	call(t, h, "POST", path+"/prompt", `{"text":"hello"}`, 204)
	answer := await("running", "run.completed")
	if !strings.Contains(body, "fleet-ok") || answer.Events[len(answer.Events)-1].Input != 20 {
		t.Fatal(body)
	}
	call(t, h, "POST", path+"/prompt", `{"text":"wait"}`, 204)
	select {
	case <-pending:
	case <-time.After(5 * time.Second):
		t.Fatal("second request missing")
	}
	call(t, h, "POST", path+"/abort", "", 204)
	await("running", "run.aborted")
	for _, status := range []string{"completed", "aborted"} {
		// The event can reach the supervisor just before its durable write completes.
		var rows []map[string]any
		for until := time.Now().Add(3 * time.Second); time.Now().Before(until); time.Sleep(10 * time.Millisecond) {
			rows, _ = readHistory(t, h, "tasks?agent="+a.ID+"&status="+status)
			if len(rows) == 1 {
				break
			}
		}
		if len(rows) != 1 || rows[0]["finishedAt"] == nil {
			t.Fatalf("missing %s task in Keel history", status)
		}
	}
	accepted, _ := readHistory(t, h, "audit?agent="+a.ID+"&action=agent.prompt&outcome=success")
	if len(accepted) != 2 {
		t.Fatalf("want two accepted submissions, got %d", len(accepted))
	}
	call(t, h, "POST", path+"/restart", "", 204)
	next := await("running", "ready")
	if next.PID == first.PID || next.Session != first.Session {
		t.Fatal(next)
	}
	call(t, h, "POST", path+"/stop", "", 204)
	await("stopped", "process.stopped")
	call(t, h, "DELETE", path, "", 204)
}
