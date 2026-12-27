package berth

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/keel"
)

type token string

func (s token) Token(context.Context) (string, error) { return string(s), nil }

func TestApproval(t *testing.T) {
	for _, state := range []string{"done", "denied", "expired", "failed", "cancelled", "abort", "wrong-tool", "missing"} {
		t.Run(state, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var calls, reads, cancels atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer bound" {
					t.Error("missing machine token")
					w.WriteHeader(403)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/v1/machine/approvals/t1:cancel" && r.Method == "POST" && state == "abort" {
					cancels.Add(1)
					fmt.Fprint(w, `{"state":"cancelled","tool":"notes__send"}`)
					return
				}
				if r.URL.Path == "/v1/machine/approvals/t1" && r.Method == "GET" {
					n := reads.Add(1)
					if n == 1 {
						w.WriteHeader(503)
						return
					}
					if n == 2 {
						fmt.Fprint(w, `{"state":"running","tool":"notes__send"}`)
						return
					}
					if state == "missing" {
						w.WriteHeader(404)
						return
					}
					if state == "wrong-tool" {
						fmt.Fprint(w, `{"state":"done","tool":"other__send","result":{"content":[{"type":"text","text":"private"}]}}`)
						return
					}
					fmt.Fprintf(w, `{"state":%q,"tool":"notes__send","result":{"content":[{"type":"text","text":"private"}],"structuredContent":{"status":"sent"}}}`, state)
					return
				}
				if r.URL.Path != "/mcp" || r.Method != "POST" {
					t.Error("unexpected route", r.URL)
					w.WriteHeader(400)
					return
				}
				var req struct {
					ID     json.RawMessage
					Method string
				}
				if json.NewDecoder(r.Body).Decode(&req) != nil {
					t.Error("invalid RPC")
					return
				}
				var body string
				switch req.Method {
				case "initialize":
					body = `{"protocolVersion":"2025-06-18","serverInfo":{"name":"berth","version":"1"},"capabilities":{"tools":{}}}`
				case "notifications/initialized":
					w.WriteHeader(202)
					return
				case "tools/list":
					body = `{"tools":[{"name":"notes__send","inputSchema":{"type":"object"}}]}`
				case "tools/call":
					calls.Add(1)
					body = `{"content":[],"structuredContent":{"status":"pending_approval","ticket":"t1","tool":"notes__send"}}`
				default:
					t.Error(req.Method)
					return
				}
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":%s}`, req.ID, body)
			}))
			defer server.Close()
			var events []string
			tools, closeClient, err := connect(ctx, server.URL, token("bound"), func(kind, text string) {
				if strings.Contains(text, "private") || strings.Contains(text, "bound") {
					t.Error("leaked result")
				}
				events = append(events, kind)
				if state == "abort" {
					cancel()
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			defer closeClient()
			if len(tools) != 1 || tools[0].Spec().Name != "mcp__berth__notes__send" {
				t.Fatal("discovery", tools)
			}
			tools[0].(*tool).interval = time.Millisecond
			out, err := tools[0].Run(ctx, &keel.Call{Args: []byte("{}")})
			want := state
			if state == "abort" {
				want = "cancelled"
			}
			if state == "missing" || state == "wrong-tool" {
				want = "failed"
			}
			if calls.Load() != 1 || !slices.Equal(events, []string{"approval.pending", "approval." + want}) {
				t.Fatalf("calls %d events %v", calls.Load(), events)
			}
			if state == "abort" {
				if err != context.Canceled || reads.Load() != 0 || cancels.Load() != 1 {
					t.Fatal(err)
				}
				return
			}
			if err != nil || out.IsError != (state != "done") || strings.Contains(fmt.Sprint(out.Content), "private") != (state == "done" || state == "failed") {
				t.Fatalf("result %+v, %v", out, err)
			}
		})
	}
}

func TestInterruptApproval(t *testing.T) {
	const success = `{"tool":"notes__send","state":"cancelled"}`
	for _, tc := range []struct {
		name       string
		codes      []int
		body, want string
	}{
		{"poll in flight", []int{200}, success, "cancelled"},
		{"timeout", []int{200}, success, "cancelled"},
		{"transient", []int{503, 200}, success, "cancelled"},
		{"outage", []int{503, 503, 503}, "private", "cancel_failed"},
		{"already decided", []int{409}, "private", "cancel_conflict"},
		{"wrong machine", []int{404}, "private", "cancel_failed"},
		{"wrong tool", []int{200}, `{"tool":"other","state":"cancelled"}`, "cancel_failed"},
		{"wrong state", []int{200}, `{"tool":"notes__send","state":"running"}`, "cancel_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			timeout := tc.name == "timeout"
			deadline := 5 * time.Second
			if timeout {
				deadline = 0
			}
			ctx, cancel := context.WithTimeout(t.Context(), deadline)
			defer cancel()
			var posts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !timeout && r.Method == "GET" && r.URL.Path == "/v1/machine/approvals/t1" {
					cancel()
					<-r.Context().Done()
					return
				}
				i := int(posts.Add(1)) - 1
				if i >= len(tc.codes) || r.Method != "POST" || r.URL.Path != "/v1/machine/approvals/t1:cancel" || r.ContentLength != 0 {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					w.WriteHeader(400)
					return
				}
				w.WriteHeader(tc.codes[i])
				fmt.Fprint(w, tc.body)
			}))
			defer srv.Close()
			var events []string
			const name = "mcp__berth__notes__send"
			tool := &tool{
				Tool: keel.Func[struct{}](keel.ToolSpec{Name: name}, nil),
				base: srv.URL, client: srv.Client(), interval: time.Millisecond,
				emit: func(kind, text string) {
					if text != name+" · t1" {
						t.Error("unexpected event text", text)
					}
					events = append(events, kind)
				},
			}
			_, err := tool.wait(ctx, "t1", "notes__send")
			want := []string{"approval.pending"}
			wantErr := context.Canceled
			if timeout {
				want = append(want, "approval.timeout")
				wantErr = context.DeadlineExceeded
			}
			want = append(want, "approval."+tc.want)
			if err != wantErr || !slices.Equal(events, want) || int(posts.Load()) != len(tc.codes) {
				t.Fatalf("err %v, events %v, POSTs %d", err, events, posts.Load())
			}
		})
	}
}

func TestInvalidOrigin(t *testing.T) {
	for _, base := range []string{"http://example.org", "https://example.org/mcp", "https://user:secret@example.org", "https://example.org?x=1"} {
		if _, _, err := connect(t.Context(), base, token(""), nil); err == nil {
			t.Fatal("unexpected origin accepted")
		}
	}
}

func TestReceiptContent(t *testing.T) {
	var r receipt
	if err := json.Unmarshal([]byte(`{"state":"done","result":{"content":[{"type":"image","mimeType":"image/png","data":"AA=="}],"structuredContent":{"id":23}}}`), &r); err != nil {
		t.Fatal(err)
	}
	got := render(*r.Result, false)
	if got.IsError || len(got.Content) != 2 || got.Content[0].Media == nil || got.Content[0].Media.Data != "AA==" || got.Details == nil {
		t.Fatal(got)
	}
}
