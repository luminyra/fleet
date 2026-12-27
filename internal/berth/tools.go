// Package berth connects a single Fleet helper to its operator's Berth.
// MCP discovery and tool execution run in the helper, never in a sandbox.
package berth

import (
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/luminyra/fleet/internal/hosted"
	"github.com/luminyra/fleet/internal/identity"
	"github.com/luminyra/keel"
	"github.com/luminyra/keel/mcp"
	"github.com/luminyra/loom"
	"github.com/luminyra/seal"
)

type notify func(kind, text string)

// Tools discovers the bound machine's tools once at startup. The server
// rechecks authorization for each call. A missing URL disables integration.
func Tools(ctx context.Context, emit func(kind, text string)) ([]keel.Tool, func(), error) {
	base := os.Getenv("FLEET_BERTH_URL")
	if base == "" {
		return nil, func() {}, nil
	}
	source, err := hosted.Tokens()
	if err != nil {
		return nil, nil, err
	}
	tools, closeClient, err := connect(ctx, base, source, emit)
	if err != nil {
		source.Close()
		return nil, nil, err
	}
	if emit != nil {
		emit("berth.connected", strconv.Itoa(len(tools)))
	}
	return tools, func() { closeClient(); source.Close() }, nil
}

func connect(ctx context.Context, base string, source seal.TokenSource, emit notify) ([]keel.Tool, func(), error) {
	u, err := url.Parse(base)
	if err != nil || !identity.Endpoint(base) || (u.Path != "" && u.Path != "/") || u.User != nil || u.RawPath != "" {
		return nil, nil, errors.New("invalid Berth service origin")
	}
	base = strings.TrimSuffix(base, "/")
	client := &http.Client{Transport: &seal.Transport{Source: source}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, err := mcp.Connect(ctx, mcp.Server{Name: "berth", URL: base + "/mcp", Client: client})
	if err != nil {
		return nil, nil, errors.New("Berth MCP connection failed")
	}
	closeClient := func() { _ = conn.Close() }
	list, err := conn.Tools(ctx)
	if err != nil {
		closeClient()
		return nil, nil, errors.New("Berth MCP discovery failed")
	}
	names := make(map[string]bool)
	for i, t := range list {
		name := t.Spec().Name
		if names[name] {
			closeClient()
			return nil, nil, errors.New("ambiguous Berth MCP tool name")
		}
		names[name] = true
		list[i] = &tool{Tool: t, base: base, client: client, emit: emit, interval: 2 * time.Second}
	}
	return list, closeClient, nil
}

type tool struct {
	keel.Tool
	base     string
	client   *http.Client
	emit     notify
	interval time.Duration
}

var ticketID = regexp.MustCompile("^[a-zA-Z0-9_-]{1,128}$")

func (t *tool) Run(ctx context.Context, call *keel.Call) (keel.Result, error) {
	result, err := t.Tool.Run(ctx, call)
	if err != nil {
		return keel.Result{}, errors.New("Berth MCP call failed")
	}
	raw, ok := result.Details.(jsontext.Value)
	var pending struct{ Status, Ticket, Tool string }
	if !ok || json.Unmarshal(raw, &pending) != nil || pending.Status != "pending_approval" {
		return result, nil
	}
	if !ticketID.MatchString(pending.Ticket) || mcp.ToolName("berth", pending.Tool) != t.Spec().Name {
		return keel.Errorf("Invalid Berth approval ticket"), nil
	}
	return t.wait(ctx, pending.Ticket, pending.Tool)
}

// Only receipt reads and idempotent cancellations may be retried. A repeat
// tools/call after a lost response could execute a side effect twice.
func (t *tool) wait(ctx context.Context, id, name string) (keel.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	state := "failed"
	text := t.Spec().Name + " · " + id
	if t.emit != nil {
		t.emit("approval.pending", text)
		defer func() { t.emit("approval."+state, text) }()
	}
	tick := time.NewTicker(t.interval)
	defer tick.Stop()
	failures := 0
	for {
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) && t.emit != nil {
				t.emit("approval.timeout", text)
			}
			state = t.cancelApproval(ctx, id, name)
			return keel.Result{}, ctx.Err()
		case <-tick.C:
		}
		read, end := context.WithTimeout(ctx, 10*time.Second)
		r, code := t.request(read, http.MethodGet, id)
		end()
		if ctx.Err() != nil {
			continue
		}
		if transient(code) && failures < 3 {
			failures++
			continue
		}
		if r == nil || r.Tool != name {
			return keel.Errorf("Berth approval result unavailable. Do not repeat this call."), nil
		}
		failures = 0
		switch r.State {
		case "pending", "running":
			continue
		case "denied", "expired", "cancelled":
			state = r.State
			return keel.Errorf("Berth approval %s", state), nil
		case "done", "failed":
			if r.Result == nil {
				return keel.Errorf("Missing Berth result"), nil
			}
			state = r.State
			return render(*r.Result, state == "failed"), nil
		default:
			return keel.Errorf("Invalid Berth approval state"), nil
		}
	}
}

type receipt struct {
	Tool, State string
	Result      *mcp.CallResult
}

// The run context is already cancelled. Complete the machine request before
// shutting down the broker, leaving time for Atoll to release the lease.
const CancelTimeout = 2 * time.Second

func (t *tool) cancelApproval(ctx context.Context, id, name string) string {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), CancelTimeout)
	defer cancel()
	for attempt := 1; ; attempt++ {
		r, code := t.request(ctx, http.MethodPost, id+":cancel")
		if code == http.StatusConflict {
			return "cancel_conflict"
		}
		if r != nil && r.Tool == name && r.State == "cancelled" {
			return "cancelled"
		}
		if !transient(code) || attempt == 3 {
			return "cancel_failed"
		}
		select {
		case <-ctx.Done():
			return "cancel_failed"
		case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
		}
	}
}

func transient(code int) bool {
	return code == 0 || code >= 500 || code == http.StatusTooManyRequests
}

func (t *tool) request(ctx context.Context, method, path string) (*receipt, int) {
	req, err := http.NewRequestWithContext(ctx, method, t.base+"/v1/machine/approvals/"+path, nil)
	if err != nil {
		return nil, http.StatusBadRequest
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return nil, 0
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, resp.StatusCode
	}
	var r receipt
	b, err := io.ReadAll(io.LimitReader(resp.Body, (4<<20)+1))
	if err != nil || len(b) > 4<<20 || json.Unmarshal(b, &r) != nil {
		return nil, resp.StatusCode
	}
	return &r, resp.StatusCode
}

func render(r mcp.CallResult, failed bool) keel.Result {
	out := keel.Result{IsError: failed || r.IsError}
	hasText := false
	for _, c := range r.Content {
		switch c.Type {
		case "text":
			hasText = true
			out.Content = append(out.Content, loom.Text(c.Text))
		case "image":
			out.Content = append(out.Content, loom.Part{Kind: loom.PartImage, Media: &loom.Media{MIMEType: c.MimeType, Data: c.Data}})
		default:
			out.Content = append(out.Content, loom.Text("[unsupported media omitted]"))
		}
	}
	if len(r.StructuredContent) > 0 {
		out.Details = r.StructuredContent
		if !hasText {
			out.Content = append(out.Content, loom.Text(string(r.StructuredContent)))
		}
	}
	if len(out.Content) == 0 {
		out.Content = append(out.Content, loom.Text("Berth returned no content."))
	}
	return out
}
