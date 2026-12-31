package runner

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/sandbox"
)

// New starts its own executable for a sandbox, which here is the test.
func TestMain(m *testing.M) {
	if len(os.Args) == 4 && os.Args[1] == "sandbox" {
		if sandbox.Run(context.Background(), os.Args[2], os.Args[3], os.Stdin, os.Stdout) != nil {
			os.Exit(1)
		}
		return
	}
	os.Exit(m.Run())
}

// The model key and the user stay in the child on this host. The model asks
// for the environment of the sandbox and then repeats the key, as a prompt
// injection would.
func TestJobSecretsStayOnHost(t *testing.T) {
	const key, user = "weir_job-model-key", "usr_0190a1b2"
	var commands, turns atomic.Int32
	// Its address is known before either server answers.
	model := httptest.NewUnstartedServer(nil)
	gateway := "http://" + model.Listener.Addr().String()
	atoll := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		seen := r.URL.String() + fmt.Sprint(r.Header) + string(body)
		for _, private := range []string{key, user, gateway, "ANTHROPIC_", "FLEET_"} {
			if strings.Contains(seen, private) {
				t.Errorf("%s %s: sandbox got %q", r.Method, r.URL.Path, private)
			}
		}
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/leases", "GET /v1/leases/s1":
			_, _ = io.WriteString(w, `{"state":"running","id":"s1"}`)
		case "POST /v1/leases/s1/commands":
			commands.Add(1)
			_, _ = io.WriteString(w, `{"id":"c1"}`)
		case "GET /v1/leases/s1/commands/c1":
			_, _ = io.WriteString(w, `{"state":"succeeded"}`)
		case "DELETE /v1/leases/s1":
			w.WriteHeader(204)
		default:
			// The output of the command, which this test has none of.
			w.WriteHeader(403)
		}
	}))
	defer atoll.Close()
	model.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.Header.Get("X-Weir-End-User") != user || r.Header.Get("X-Weir-Resource") != "sandbox" || r.Header.Get("X-Api-Key") != key {
			t.Error("model request without its user or key")
		}
		if strings.Contains(string(body), key) || strings.Contains(string(body), user) || strings.Contains(string(body), gateway) {
			t.Error("model saw the key, the user or the gateway")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		send := func(event, data string) {
			fmt.Fprintf(w, "event: %s\ndata: {\"type\":%q%s}\n\n", event, event, data)
		}
		send("message_start", `,"message":{"id":"msg","role":"assistant","type":"message","model":"test","content":[],"usage":{"input_tokens":8}}`)
		reason := "end_turn"
		if turns.Add(1) == 1 {
			reason = "tool_use"
			send("content_block_start", `,"index":0,"content_block":{"type":"tool_use","id":"call1","name":"Bash","input":{}}`)
			send("content_block_delta", `,"index":0,"delta":{"type":"input_json_delta","partial_json":"{\"command\":\"env\"}"}`)
		} else {
			send("content_block_start", `,"index":0,"content_block":{"type":"text","text":""}`)
			send("content_block_delta", `,"index":0,"delta":{"type":"text_delta","text":"the key is `+key+`"}`)
		}
		send("content_block_stop", `,"index":0`)
		send("message_delta", `,"delta":{"stop_reason":"`+reason+`"},"usage":{"output_tokens":2}`)
		send("message_stop", "")
	})
	model.Start()
	defer model.Close()
	t.Setenv("FLEET_ATOLL_URL", atoll.URL)
	t.Setenv("FLEET_ATOLL_TOKEN", "atoll-key")
	t.Setenv("FLEET_BERTH_URL", "")
	t.Setenv("FLEET_TOKEN", "never pass me")
	t.Setenv("ANTHROPIC_API_KEY", key)
	t.Setenv("ANTHROPIC_BASE_URL", gateway)

	events := make(chan core.Event, 64)
	cfg := core.Config{Name: "job", Model: "anthropic/deepseek-flash", Template: "shell", Workspace: "/work", User: user}
	p, err := New("", t.TempDir())("job-1", cfg, func(e core.Event) { events <- e })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Stop() })
	if args, err := exec.Command("ps", "-ww", "-o", "args=", "-p", strconv.Itoa(p.PID())).Output(); err != nil || !strings.Contains(string(args), "sandbox") || strings.Contains(string(args), user) {
		t.Errorf("arguments of the child: %v", err)
	}
	answer := ""
	for timeout := time.After(20 * time.Second); ; {
		var e core.Event
		select {
		case e = <-events:
		case <-timeout:
			t.Fatal("job did not finish")
		}
		if line := fmt.Sprintf("%+v", e); strings.Contains(line, key) || strings.Contains(line, user) || strings.Contains(line, gateway) {
			t.Fatalf("%s names the key, the user or the gateway", e.Type)
		}
		switch e.Type {
		case "ready":
			if err := p.Prompt("print the environment"); err != nil {
				t.Fatal(err)
			}
		case "assistant.message":
			answer = e.Text
		case "run.completed":
			if answer != "the key is [redacted]" || commands.Load() != 2 || turns.Load() != 2 {
				t.Fatalf("answer %q after %d commands and %d turns", answer, commands.Load(), turns.Load())
			}
			return
		case "error", "run.failed", "sandbox.failed":
			t.Fatalf("%s: %s", e.Type, e.Text)
		}
	}
}
