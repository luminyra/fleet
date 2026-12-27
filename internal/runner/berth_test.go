package runner

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/sandbox"
)

type countedTokens struct{ seq atomic.Int32 }

func (s *countedTokens) Token(context.Context) (string, error) {
	return fmt.Sprintf("test-token-%d", s.seq.Add(1)), nil
}

// The child receives only the broker descriptor and public endpoint. Exercise
// the actual Keel transport instead of a replacement implementation.
func TestBoundBroker(t *testing.T) {
	if os.Getenv("FLEET_TEST_BROKER") == "child" {
		if strings.Contains(strings.Join(os.Environ(), " "), "test-token-") {
			t.Fatal("credential in child environment")
		}
		if err := sandbox.RunHosted(t.Context(), "fleet-test", "anthropic/test", os.Getenv("TEST_WORKSPACE"), os.Stdin, os.Stdout); err != nil {
			t.Fatal(err)
		}
		return
	}
	for _, action := range []string{"complete", "abort", "stop"} {
		t.Run(action, func(t *testing.T) { testBoundRun(t, action) })
	}
}

func testBoundRun(t *testing.T, action string) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != fmt.Sprintf("Bearer test-token-%d", n.Add(1)) {
			t.Error("unexpected request or stale token")
			w.WriteHeader(401)
			return
		}
		if action != "complete" && r.URL.Path == "/v1/machine/approvals/approval1:cancel" && r.Method == "POST" {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"state":"cancelled","tool":"demo__hello"}`)
			return
		}
		if action == "complete" && r.URL.Path == "/v1/machine/approvals/approval1" && r.Method == "GET" {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"state":"done","tool":"demo__hello","result":{"content":[{"type":"text","text":"private-hello-result"}]}}`)
			return
		}
		if r.URL.Path != "/mcp" || r.Method != "POST" {
			t.Error("invalid Berth request")
			w.WriteHeader(400)
			return
		}
		var msg struct {
			ID     any
			Method string
			Params struct{ Name string }
		}
		if json.NewDecoder(r.Body).Decode(&msg) != nil {
			t.Error("invalid MCP request")
			return
		}
		var result json.RawMessage
		switch msg.Method {
		case "initialize":
			result = json.RawMessage(`{"protocolVersion":"2025-11-25","serverInfo":{"name":"berth"}}`)
		case "notifications/initialized":
			w.WriteHeader(202)
			return
		case "tools/list":
			result = json.RawMessage(`{"tools":[{"name":"demo__hello","inputSchema":{"type":"object"}}]}`)
		case "tools/call":
			if msg.Params.Name != "demo__hello" {
				t.Error("wrong upstream tool")
			}
			result = json.RawMessage(`{"content":[],"structuredContent":{"status":"pending_approval","tool":"demo__hello","ticket":"approval1"}}`)
		default:
			t.Errorf("unexpected method %s", msg.Method)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": result})
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestBoundBroker$")
	workspace, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var turns atomic.Int32
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		payload := string(body)
		if strings.Contains(payload, "test-token-") || !strings.Contains(payload, "mcp__berth__demo__hello") || strings.Contains(payload, `"name":"Bash"`) || strings.Contains(payload, `"name":"Write"`) {
			t.Error("model saw invalid tools or credentials")
		}
		step := turns.Add(1)
		if step == 2 && !strings.Contains(payload, "private-hello-result") {
			t.Error("tool output missing from model request")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		send := func(event, data string) {
			fmt.Fprintf(w, "event: %s\ndata: {\"type\":%q%s}\n\n", event, event, data)
		}
		send("message_start", `,"message":{"id":"msg","role":"assistant","type":"message","model":"test","content":[],"usage":{"input_tokens":8}}`)
		reason := "end_turn"
		if step == 1 {
			reason = "tool_use"
			send("content_block_start", `,"index":0,"content_block":{"type":"tool_use","id":"call1","name":"mcp__berth__demo__hello","input":{}}`)
			send("content_block_delta", `,"index":0,"delta":{"type":"input_json_delta","partial_json":"{}"}`)
		} else {
			send("content_block_start", `,"index":0,"content_block":{"type":"text","text":""}`)
			send("content_block_delta", `,"index":0,"delta":{"type":"text_delta","text":"completed"}`)
		}
		send("content_block_stop", `,"index":0`)
		send("message_delta", `,"delta":{"stop_reason":"`+reason+`"},"usage":{"output_tokens":2}`)
		send("message_stop", "")
	}))
	defer model.Close()
	cmd.Env = []string{"FLEET_TEST_BROKER=child", "TEST_WORKSPACE=" + workspace, "HOME=" + t.TempDir(), "ANTHROPIC_BASE_URL=" + model.URL, "ANTHROPIC_API_KEY=model-key"}
	stop, err := attachBroker(cmd, new(countedTokens), srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	defer cmd.ExtraFiles[0].Close()
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	sc := bufio.NewScanner(out)
	answered := false
	var statuses []string
	for sc.Scan() {
		line := sc.Text()
		if strings.Contains(line, "test-token-") || strings.Contains(line, "private-hello-result") {
			t.Error("credential or raw tool result on event stream")
		}
		if line == "PASS" {
			continue
		}
		evt, err := decode(sc.Bytes())
		if err != nil {
			t.Errorf("invalid RPC frame: %q", line)
			continue
		}
		if strings.HasPrefix(evt.Type, "approval.") || evt.Type == "berth.connected" {
			statuses = append(statuses, evt.Type)
		}
		if evt.Type == "ready" {
			fmt.Fprintln(input, `{"type":"prompt","id":"1","text":"hello"}`)
		}
		if evt.Type == "approval.pending" {
			switch action {
			case "abort":
				fmt.Fprintln(input, `{"type":"abort","id":"2"}`)
			case "stop":
				input.Close()
			}
		}
		if evt.Type == "run.aborted" && action == "abort" {
			answered = true
			input.Close()
		}
		if evt.Type == "assistant.message" && evt.Text == "completed" {
			answered = true
			input.Close()
		}
	}
	want, turnsExpected := "approval.done", int32(2)
	if action != "complete" {
		want, turnsExpected = "approval.cancelled", 1
	}
	if got := strings.Join(statuses, ","); got != "berth.connected,approval.pending,"+want {
		t.Errorf("unexpected tool events: %s", got)
	}
	if err := cmd.Wait(); err != nil || (!answered && action != "stop") || turns.Load() != turnsExpected || n.Load() != 5 {
		t.Fatalf("child failed: %v (%d MCP requests, %d model turns)", err, n.Load(), turns.Load())
	}
}

func TestBoundCommand(t *testing.T) {
	dir := t.TempDir()
	cfg := core.Config{Model: "anthropic/foo", Workspace: dir, BerthMachineID: "machine_0190a1b2-0000-7000-8000-0000000000a1"}
	first, _, _, err := command("keel", dir, "agent", cfg, true)
	if err != nil || first.Args[1] != "hosted" || first.Args[4] != dir {
		t.Fatal("expected read-only SDK process", err)
	}
	cfg.BerthMachineID = "machine_0190a1b2-0000-7000-8000-0000000000a2"
	second, _, _, err := command("keel", dir, "agent", cfg, true)
	if err != nil || second.Args[2] == first.Args[2] {
		t.Fatal("history shared across machines")
	}
	cfg.Template = "go"
	box, _, _, err := command("keel", dir, "agent", cfg, true)
	if err != nil || box.Args[1] != "sandbox" {
		t.Fatal("sandbox downgraded to host process")
	}
	t.Setenv("FLEET_BERTH_URL", "https://berth.test")
	t.Setenv("FLEET_BERTH_ISSUER", "https://ward.test")
	if _, err := New("keel", dir)("ABCDEFGHIJKLMNOPQRSTUVWXYZ", cfg, func(core.Event) {}); err == nil || !strings.Contains(err.Error(), "Berth") && !strings.Contains(err.Error(), ".berth") {
		t.Fatalf("unregistered machine must fail before sandbox launch: %v", err)
	}
}
