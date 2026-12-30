package sandbox

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	atoll "github.com/luminyra/atoll/sdk/go"
	"github.com/luminyra/keel"
	"github.com/luminyra/keel/keeltest"
)

func settings(t *testing.T, h http.HandlerFunc) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	t.Setenv("FLEET_ATOLL_URL", srv.URL)
	t.Setenv("FLEET_BERTH_URL", "")
	t.Setenv("FLEET_ATOLL_TOKEN", "atoll-key")
	t.Setenv("ANTHROPIC_API_KEY", "model-key")
}

func TestSandbox(t *testing.T) {
	t.Run("Atoll", func(t *testing.T) { testSandbox(t, false) })
	t.Run("AtollWithBerth", func(t *testing.T) { testSandbox(t, true) })
}

const pluginName = "mcp__berth__example__check"

type pluginTool struct {
	name string
	emit func(kind, text string)
}

func (p pluginTool) Spec() keel.ToolSpec {
	return keel.ToolSpec{Name: p.name, Description: "Checks a private record", Schema: []byte(`{"type":"object","properties":{"id":{"type":"string"}}}`)}
}
func (p pluginTool) Run(_ context.Context, call *keel.Call) (keel.Result, error) {
	p.emit("approval.pending", "request-id")
	p.emit("approval.done", "request-id")
	return keel.Text("private-result"), nil
}

func testSandbox(t *testing.T, withBerth bool) {
	var stopped, read atomic.Bool
	settings(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer atoll-key" || r.Header.Get("X-API-Key") != "" {
			t.Error("unexpected credential")
		}
		data, _ := io.ReadAll(r.Body)
		if strings.Contains(string(data), "key") || strings.Contains(string(data), "berth.invalid") ||
			strings.Contains(string(data), "private-") || strings.Contains(string(data), "ward-consumer") {
			t.Error("credential sent to sandbox")
		}
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/leases":
			if string(data) != `{"template":"python"}` {
				t.Errorf("unexpected lease payload %s", data)
			}
			_, _ = io.WriteString(w, `{"state":"running","id":"s1"}`)
		case "GET /v1/leases/s1":
			_, _ = io.WriteString(w, `{"state":"running","id":"s1"}`)
		case "POST /v1/leases/s1/commands":
			if !strings.Contains(string(data), "mkdir -p /work") {
				t.Error("unexpected command")
			}
			_, _ = io.WriteString(w, `{"id":"init"}`)
		case "GET /v1/leases/s1/commands/init":
			_, _ = io.WriteString(w, `{"state":"succeeded"}`)
		case "GET /v1/leases/s1/files/real":
			_ = json.NewEncoder(w).Encode(frame{"path": r.URL.Query().Get("path")})
		case "GET /v1/leases/s1/files":
			if r.URL.Query().Get("path") != "/work/example" {
				t.Error("wrong path")
			}
			read.Store(true)
			_, _ = io.WriteString(w, "sandbox-only")
		case "DELETE /v1/leases/s1":
			stopped.Store(true)
			w.WriteHeader(204)
		default:
			t.Errorf("unexpected Atoll request %s", r.URL.Path)
			w.WriteHeader(403)
		}
	})
	abortAt := int32(3)
	if withBerth {
		t.Setenv("FLEET_BERTH_URL", "https://berth.invalid")
		abortAt++
	}
	var n atomic.Int32
	pending := make(chan struct{})
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if r.Header.Get("X-Api-Key") != "model-key" || r.URL.Path != "/v1/messages" || strings.Contains(string(b), "atoll-key") || strings.Contains(string(b), "berth.invalid") ||
			strings.Contains(string(b), pluginName) != withBerth {
			t.Error("unexpected model request")
		}
		step := n.Add(1)
		if step == abortAt {
			close(pending)
			select {
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
			}
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		send := func(kind string, d frame) {
			d["type"] = kind
			data, _ := json.Marshal(d)
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", kind, data)
		}
		send("message_start", frame{"message": frame{"id": "msg", "role": "assistant", "type": "message", "model": "test", "content": []any{}, "usage": frame{"input_tokens": 8}}})
		why := "end_turn"
		if step == 1 {
			why = "tool_use"
			send("content_block_start", frame{"index": 0, "content_block": frame{"type": "tool_use", "id": "call1", "name": "Read", "input": frame{}}})
			send("content_block_delta", frame{"index": 0, "delta": frame{"type": "input_json_delta", "partial_json": `{"file_path":"example"}`}})
		} else if withBerth && step == 2 {
			why = "tool_use"
			send("content_block_start", frame{"index": 0, "content_block": frame{"type": "tool_use", "id": "call2", "name": pluginName, "input": frame{}}})
			send("content_block_delta", frame{"index": 0, "delta": frame{"type": "input_json_delta", "partial_json": `{"id":"private-argument"}`}})
		} else {
			if withBerth && !strings.Contains(string(b), "private-result") {
				t.Error("approval result missing from next model request")
			}
			if !strings.Contains(string(b), "sandbox-only") {
				t.Error("missing sandbox file")
			}
			send("content_block_start", frame{"index": 0, "content_block": frame{"type": "text", "text": ""}})
			send("content_block_delta", frame{"index": 0, "delta": frame{"type": "text_delta", "text": "done-reading"}})
		}
		send("content_block_stop", frame{"index": 0})
		send("message_delta", frame{"delta": frame{"stop_reason": why}, "usage": frame{"output_tokens": 2}})
		send("message_stop", frame{})
	}))
	defer model.Close()
	t.Setenv("ANTHROPIC_BASE_URL", model.URL)
	input, send := io.Pipe()
	output, writer := io.Pipe()
	defer send.Close()
	defer output.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 7*time.Second)
	defer cancel()
	done := make(chan error, 1)
	var closed atomic.Bool
	go func() {
		defer writer.Close()
		defer input.Close()
		if withBerth {
			done <- runSandbox(ctx, "python", "anthropic/test", input, writer, func(_ context.Context, emit func(string, string)) ([]keel.Tool, func(), error) {
				return []keel.Tool{pluginTool{name: pluginName, emit: emit}}, func() { closed.Store(true) }, nil
			})
		} else {
			done <- Run(ctx, "python", "anthropic/test", input, writer)
		}
	}()
	scanner := bufio.NewScanner(output)
	wait := func(needle string) {
		t.Helper()
		for scanner.Scan() {
			line := scanner.Text()
			if strings.Contains(line, "sandbox-only") || strings.Contains(line, "-key") || strings.Contains(line, "private-") || strings.Contains(line, "berth.invalid") {
				t.Fatal("private field exposed")
			}
			if strings.Contains(line, needle) {
				return
			}
		}
		t.Fatalf("no %q frame", needle)
	}
	wait(`"type":"sandbox.created"`)
	wait(`"type":"ready"`)
	fmt.Fprintln(send, `{"type":"prompt","id":"prompt","text":"read"}`)
	wait("tool.completed")
	if withBerth {
		wait("approval.pending")
		wait("approval.done")
		wait("tool.completed")
	}
	wait("done-reading")
	wait("run.completed")
	fmt.Fprintln(send, `{"type":"prompt","id":"prompt","text":"abort me"}`)
	wait("abort me")
	select {
	case <-pending:
	case <-ctx.Done():
		t.Fatal("prompt not started")
	}
	fmt.Fprintln(send, `{"type":"abort","id":"abort"}`)
	wait(`"status":"aborted"`)
	send.Close()
	wait("sandbox.released")
	if err := <-done; err != nil || !stopped.Load() || !read.Load() || closed.Load() != withBerth {
		t.Fatal(err, stopped.Load(), read.Load())
	}
}

func TestCancelStarting(t *testing.T) {
	var stopped atomic.Bool
	pending := make(chan struct{})
	settings(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "POST":
			_, _ = io.WriteString(w, `{"id":"s1","state":"starting"}`)
		case "GET":
			close(pending)
			select {
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
			}
		case "DELETE":
			stopped.Store(true)
			w.WriteHeader(204)
		}
	})
	in, w := io.Pipe()
	defer in.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, "python", "anthropic/test", in, io.Discard) }()
	select {
	case <-pending:
	case <-ctx.Done():
		t.Fatal("create missing")
	}
	w.Close()
	if err := <-done; err == nil || !stopped.Load() {
		t.Fatal("pending lease not stopped")
	}
}

// A lease that expires while the agent is idle must end the RPC process.
// A failed release must never be acknowledged as a successful release.
func TestExpiry(t *testing.T) {
	var polls, stops atomic.Int32
	settings(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/leases":
			_, _ = io.WriteString(w, `{"state":"running","id":"s1"}`)
		case "POST /v1/leases/s1/commands":
			_, _ = io.WriteString(w, `{"id":"init"}`)
		case "GET /v1/leases/s1/commands/init":
			_, _ = io.WriteString(w, `{"state":"succeeded"}`)
		case "GET /v1/leases/s1":
			if polls.Add(1) == 1 {
				_ = json.NewEncoder(w).Encode(frame{"state": "running", "id": "s1", "expires_at": time.Now().Add(100 * time.Millisecond)})
			} else {
				_, _ = io.WriteString(w, `{"state":"ended","id":"s1"}`)
			}
		case "DELETE /v1/leases/s1":
			stops.Add(1)
			http.Error(w, "sensitive-api-error", http.StatusForbidden)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(403)
		}
	})
	r, w := io.Pipe()
	defer r.Close()
	defer w.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var events strings.Builder
	err := Run(ctx, "python", "anthropic/test", r, &events)
	lines := events.String()
	if err == nil || polls.Load() != 2 || stops.Load() != 1 || !strings.Contains(lines, "sandbox.failed") || strings.Contains(lines, "sandbox.released") || strings.Contains(lines, "sensitive-api-error") {
		t.Fatalf("lease lifecycle: %q, %v", lines, err)
	}
}

func TestProviders(t *testing.T) {
	t.Setenv("OPENAI_API_KEY", "sample")
	t.Setenv("OPENAI_BASE_URL", "http://127.0.0.1:1")
	for _, ref := range []string{"openai/custom", "gpt-5", "codex-1"} {
		t.Run(ref, func(t *testing.T) {
			m, err := Resolve(ref)
			if err != nil || m.Info().Dialect != "responses" {
				t.Fatal(ref, err)
			}
		})
	}
	t.Setenv("OPENAI_API_KEY", "")
	for _, ref := range []string{"openai/session", "openai/", "unsupported/name"} {
		t.Run(ref, func(t *testing.T) {
			if _, err := Resolve(ref); err == nil {
				t.Fatalf("%q should fail", ref)
			}
		})
	}
}

func TestRejectToolShadowing(t *testing.T) {
	for _, name := range []string{"Read", "Bash", "mcp__other__api", "mcp__berth__"} {
		closed := false
		rpc := newStream(io.Discard, func() {})
		_, _, err := rpc.plugins(t.Context(), func(_ context.Context, _ func(string, string)) ([]keel.Tool, func(), error) {
			return []keel.Tool{pluginTool{name: name}}, func() { closed = true }, nil
		})
		if err == nil || !closed {
			t.Fatalf("unsafe tool %s accepted or connection not closed", name)
		}
	}
}

// Keel runs outlive their Submit context. Stopping a worker must explicitly
// abort the session and let any approval poll stop before the client closes.
func TestSessionStopsPendingApproval(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started, stopped := make(chan struct{}), make(chan struct{})
	pending := keel.Func(keel.ToolSpec{Name: pluginName, Schema: []byte(`{"type":"object"}`)}, func(run context.Context, _ *keel.Call, _ struct{}) (keel.Result, error) {
		close(started)
		<-run.Done()
		close(stopped)
		return keel.Result{}, run.Err()
	})
	var reply keeltest.Reply
	reply.Calls = append(reply.Calls, keeltest.Call(pluginName, "{}"))
	agent := keel.Agent{Model: keeltest.New(reply), Policy: keel.Policy{Mode: keel.ModeBypass}, Tools: []keel.Tool{pending}}
	cmds := make(chan command, 1)
	cmds <- command{Type: "prompt", Text: "await approval"}
	done := make(chan error, 1)
	go func() { done <- serve(ctx, newStream(io.Discard, cancel), cmds, agent, "session", nil, atoll.Info{}) }()
	select {
	case <-started:
		cancel()
	case <-ctx.Done():
		t.Fatal("approval not started")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	select {
	case <-stopped:
	default:
		t.Fatal("approval still running on session shutdown")
	}
}

func TestDiscoveryFailureBeforeLease(t *testing.T) {
	settings(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected lease request") })
	var events strings.Builder
	input, send := io.Pipe()
	defer input.Close()
	defer send.Close()
	err := runSandbox(t.Context(), "python", "anthropic/test", input, &events, func(context.Context, func(string, string)) ([]keel.Tool, func(), error) {
		return nil, nil, fmt.Errorf("sensitive upstream detail")
	})
	if err == nil || !strings.Contains(events.String(), "sandbox.failed") || strings.Contains(events.String(), "sensitive") {
		t.Fatalf("unexpected failure %v %q", err, events.String())
	}
}
