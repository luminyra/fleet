package fleet_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/luminyra/fleet/sdk/go"
)

type exchange struct {
	request  string
	body     string
	status   int
	response string
}

// serve checks requests against the public HTTP contract, including the
// different bearer credentials behind a single reverse proxy.
func serve(t *testing.T, exchanges ...exchange) (*fleet.Admin, *fleet.Jobs) {
	t.Helper()
	var count atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := int(count.Add(1)) - 1
		if i >= len(exchanges) {
			t.Errorf("unexpected request %s", r.RequestURI)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		step := exchanges[i]
		token := "admin-token"
		if strings.HasPrefix(r.URL.Path, "/proxy/v1/jobs") {
			token = "jobs-token"
		}
		if r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("wrong credential")
		}
		if got := r.Method + " " + strings.TrimPrefix(r.RequestURI, "/proxy"); got != step.request || !strings.HasPrefix(r.RequestURI, "/proxy/") {
			t.Errorf("got %s, want %s", got, step.request)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		if step.body == "" {
			if len(body) != 0 {
				t.Errorf("%s: unexpected body", step.request)
			}
		} else {
			var got, want any
			if r.Header.Get("Content-Type") != "application/json" || json.Unmarshal(body, &got) != nil || json.Unmarshal([]byte(step.body), &want) != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("%s: body %s, want %s", step.request, body, step.body)
			}
		}
		if step.status == http.StatusTemporaryRedirect {
			w.Header().Set("Location", "/redirected")
		}
		w.WriteHeader(step.status)
		_, _ = io.WriteString(w, step.response)
	}))
	t.Cleanup(func() {
		server.Close()
		if got := int(count.Load()); got != len(exchanges) {
			t.Errorf("got %d calls, want %d", got, len(exchanges))
		}
	})
	client := server.Client()
	admin, err := fleet.NewAdmin(server.URL+"/proxy/", "admin-token", client)
	check(t, err)
	jobs, err := fleet.NewJobs(server.URL+"/proxy", "jobs-token", client)
	check(t, err)
	if client.CheckRedirect != nil {
		t.Fatal("SDK changed the supplied client")
	}
	return admin, jobs
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestAgentLifecycle(t *testing.T) {
	const config = `{"name":"review","workspace":"/work","template":"shell","model":"m","node":"auto","berthMachineId":"machine_1"}`
	a, _ := serve(t,
		exchange{"GET /api/agents", "", 200, `[{"id":"a"}]`},
		exchange{"GET /api/agents?offset=0", "", 200, `{"items":[],"total":0}`},
		exchange{"GET /api/agents?assignedNode=east&limit=4&offset=8&q=a+%26+b&status=busy", "", 200, `{"items":[{"name":"a & b"}],"summary":{"total":23}}`},
		exchange{"POST /api/agents", config, 201, `{"id":"a"}`},
		exchange{"PUT /api/agents/a", config, 200, `{"id":"a","name":"review"}`},
		exchange{"POST /api/agents/a/start", "", 204, ""},
		exchange{"POST /api/agents/a/prompt", `{"text":"hello"}`, 204, ""},
		exchange{"GET /api/agents/a", "", 200, `{"events":[{"type":"message","text":"ok"}],"samples":[{"container":{"cpu":0.2}}]}`},
		exchange{"POST /api/agents/a/abort", "", 204, ""},
		exchange{"POST /api/agents/a/restart", "", 204, ""},
		exchange{"POST /api/agents/a/stop", "", 204, ""},
		exchange{"DELETE /api/agents/a", "", 204, ""},
	)
	ctx := t.Context()
	all, err := a.AllAgents(ctx)
	check(t, err)
	first, err := a.ListAgents(ctx, fleet.AgentQuery{})
	check(t, err)
	page, err := a.ListAgents(ctx, fleet.AgentQuery{AssignedNode: "east", Limit: 4, Offset: 8, Query: "a & b", Status: "busy"})
	check(t, err)
	if len(all) != 1 || all[0].ID != "a" || first.Items == nil || page.Summary.Total != 23 || len(page.Items) != 1 || page.Items[0].Name != "a & b" {
		t.Fatal("incorrect catalog")
	}
	cfg := fleet.Config{Name: "review", Workspace: "/work", Template: "shell", Model: "m", Node: "auto", BerthMachineID: "machine_1"}
	agent, err := a.CreateAgent(ctx, cfg)
	check(t, err)
	agent, err = a.UpdateAgent(ctx, agent.ID, cfg)
	check(t, err)
	check(t, a.StartAgent(ctx, agent.ID))
	check(t, a.SubmitPrompt(ctx, agent.ID, "hello"))
	current, err := a.GetAgent(ctx, agent.ID)
	check(t, err)
	if len(current.Events) != 1 || current.Events[0].Text != "ok" || len(current.Samples) != 1 || current.Samples[0].Container == nil || current.Samples[0].Container.CPU == nil || *current.Samples[0].Container.CPU != 0.2 {
		t.Fatal("incorrect details")
	}
	check(t, a.AbortAgent(ctx, agent.ID))
	check(t, a.RestartAgent(ctx, agent.ID))
	check(t, a.StopAgent(ctx, agent.ID))
	check(t, a.DeleteAgent(ctx, agent.ID))
}

func TestPlacementAndSnapshots(t *testing.T) {
	a, _ := serve(t,
		exchange{"GET /api/info", "", 200, `{"batches":true,"nodes":[{"id":"east","admission":{"paused":true}}]}`},
		exchange{"GET /api/crew", "", 200, `{"enabled":true}`},
		exchange{"GET /api/tide", "", 200, `{"leaseSeconds":24}`},
		exchange{"GET /api/tug", "", 200, `{"services":[{"name":"fleet"}]}`},
		exchange{"GET /api/metrics", "", 200, "metric 2\n"},
		exchange{"GET /api/telemetry", "", 200, "counter 4\n"},
		exchange{"POST /api/nodes/east/pause", "{}", 204, ""},
		exchange{"POST /api/nodes/east/limit", `{"limit":4}`, 204, ""},
		exchange{"POST /api/nodes/east/resume", "{}", 204, ""},
		exchange{"POST /api/nodes/east/reset", "{}", 204, ""},
	)
	ctx := t.Context()
	info, err := a.Info(ctx)
	check(t, err)
	crew, err := a.Crew(ctx)
	check(t, err)
	tide, err := a.Tide(ctx)
	check(t, err)
	tug, err := a.Tug(ctx)
	check(t, err)
	metrics, err := a.Metrics(ctx)
	check(t, err)
	telemetry, err := a.Telemetry(ctx)
	check(t, err)
	if !info.Batches || len(info.Nodes) != 1 || info.Nodes[0].Admission == nil || !info.Nodes[0].Admission.Paused || !crew.Enabled || tide.LeaseSeconds != 24 || len(tug.Services) != 1 || metrics != "metric 2\n" || telemetry != "counter 4\n" {
		t.Fatal("incorrect snapshots")
	}
	check(t, a.PauseNode(ctx, "east"))
	check(t, a.LimitNode(ctx, "east", 4))
	check(t, a.ResumeNode(ctx, "east"))
	check(t, a.ResetNodeLimit(ctx, "east"))
}

func TestHistoryAndBatches(t *testing.T) {
	a, _ := serve(t,
		exchange{"GET /api/tasks?agent=a&cursor=prev&limit=2&status=failed", "", 200, `{"items":[{"agentId":"a"}],"nextCursor":"next"}`},
		exchange{"GET /api/audit?action=stop&actor=u&agent=a&cursor=c&limit=1&outcome=ok", "", 200, `{"items":[{"actorId":"u"}]}`},
		exchange{"POST /api/batches/preview", `{"all":true,"action":"stop","assignedNode":"east","q":"worker"}`, 200, `{"total":2,"token":"confirm"}`},
		exchange{"POST /api/batches", `{"token":"confirm"}`, 202, `{"id":"b"}`},
		exchange{"GET /api/batches", "", 200, `{"items":[{"id":"b"}]}`},
		exchange{"GET /api/batches/b?limit=5&offset=1", "", 200, `{"batch":{"id":"b"},"failures":[{"agentId":"a"}]}`},
		exchange{"POST /api/batches/b/cancel", "{}", 202, "{}"},
	)
	ctx := t.Context()
	tasks, err := a.ListTasks(ctx, fleet.TaskQuery{Agent: "a", Cursor: "prev", Limit: 2, Status: "failed"})
	check(t, err)
	audit, err := a.ListAudit(ctx, fleet.AuditQuery{AgentID: "a", ActorID: "u", Action: "stop", Outcome: "ok", Cursor: "c", Limit: 1})
	check(t, err)
	if tasks.NextCursor != "next" || len(audit.Items) != 1 || audit.Items[0].ActorID != "u" {
		t.Fatal("incorrect history")
	}
	preview, err := a.PreviewBatch(ctx, fleet.BatchSelection{Action: "stop", All: true, AssignedNode: "east", Query: "worker"})
	check(t, err)
	batch, err := a.SubmitBatch(ctx, preview.Token)
	check(t, err)
	list, err := a.ListBatches(ctx)
	check(t, err)
	record, err := a.GetBatch(ctx, batch.ID, 1, 5)
	check(t, err)
	if preview.Total != 2 || len(list) != 1 || list[0].ID != "b" || len(record.Failures) != 1 || record.Failures[0].AgentID != "a" {
		t.Fatal("incorrect batch details")
	}
	check(t, a.CancelBatch(ctx, batch.ID))
}

func TestJobs(t *testing.T) {
	const body = `{"requestKey":"review:1","prompt":"检查"}`
	const job = `{"id":"j","status":"starting","version":1}`
	const done = `{"id":"j","status":"succeeded","version":3,"result":"ok","input":4,"output":2}`
	_, j := serve(t,
		exchange{"POST /v1/jobs", body, 202, job},
		exchange{"POST /v1/jobs", body, 200, job},
		exchange{"GET /v1/jobs/j/events?after=1", "", 200, `{"events":[{"seq":2,"status":"running","at":"2026-01-01T10:00:00Z"}]}`},
		exchange{"DELETE /v1/jobs/j", "", 202, `{"status":"cancel_requested"}`},
		exchange{"GET /v1/jobs/j", "", 200, done},
		exchange{"DELETE /v1/jobs/j", "", 200, done},
	)
	ctx := t.Context()
	first, created, err := j.Create(ctx, "review:1", "检查")
	check(t, err)
	replay, again, err := j.Create(ctx, "review:1", "检查")
	check(t, err)
	if !created || again || first != replay || first.Terminal() {
		t.Fatal("incorrect replay")
	}
	events, err := j.Events(ctx, first.ID, first.Version)
	check(t, err)
	if len(events) != 1 || events[0].Seq != 2 || events[0].At.IsZero() {
		t.Fatal("incorrect cursor")
	}
	pending, cancelling, err := j.Cancel(ctx, first.ID)
	check(t, err)
	if !cancelling || pending.Terminal() {
		t.Fatal("cancel should be pending")
	}
	final, err := j.Get(ctx, first.ID)
	check(t, err)
	late, stillPending, err := j.Cancel(ctx, first.ID)
	check(t, err)
	if !final.Terminal() || final.Result != "ok" || late != final || stillPending {
		t.Fatal("late cancellation")
	}
	_, u := serve(t, exchange{"POST /v1/jobs", `{"requestKey":"review:1","prompt":"检查","user":"usr_1"}`, 202, job})
	if _, _, err := u.CreateFor(ctx, "usr_1", "review:1", "检查"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := u.CreateFor(ctx, "", "review:1", "检查"); err == nil {
		t.Fatal("empty user accepted")
	}
	for _, status := range []string{"unknown", "failed", "cancelled"} {
		if !(fleet.Job{Status: status}).Terminal() {
			t.Errorf("expected terminal %s", status)
		}
	}
}

func TestErrors(t *testing.T) {
	a, j := serve(t,
		exchange{"GET /api/info", "", 403, `{"error":"forbidden admin-token"}`},
		exchange{"GET /v1/jobs/j", "", 404, ""},
		exchange{"GET /api/info", "", 307, ""},
		exchange{"GET /api/info", "", 200, "{} {}"},
		exchange{"GET /api/info", "", 200, "null"},
	)
	ctx := t.Context()
	var apiErr *fleet.Error
	if _, err := a.Info(ctx); !errors.As(err, &apiErr) || apiErr.StatusCode != 403 || !strings.Contains(err.Error(), "forbidden") || strings.Contains(err.Error(), "admin-token") {
		t.Errorf("admin error %v", err)
	}
	if _, err := j.Get(ctx, "j"); !errors.As(err, &apiErr) || apiErr.StatusCode != 404 || apiErr.Message != "" {
		t.Errorf("jobs error %v", err)
	}
	if _, err := a.Info(ctx); !errors.As(err, &apiErr) || apiErr.StatusCode != 307 {
		t.Errorf("redirect %v", err)
	}
	for range 2 {
		if _, err := a.Info(ctx); err == nil {
			t.Error("invalid JSON accepted")
		}
	}
}

func TestInvalidRequests(t *testing.T) {
	for _, base := range []string{"", "http://example.com", "https://u:p@example.com", "https://example.com?x", "https://example.com#x"} {
		if _, err := fleet.NewAdmin(base, "token", nil); err == nil {
			t.Errorf("accepted %s", base)
		}
	}
	for _, token := range []string{"", "a b", "x\r\n"} {
		if _, err := fleet.NewJobs("https://example.com", token, nil); err == nil {
			t.Error("invalid token accepted")
		}
	}
	a, j := serve(t)
	ctx := t.Context()
	for _, id := range []string{"", ".", "..", "../other", "x/y", "a\\b"} {
		if err := a.DeleteAgent(ctx, id); err == nil {
			t.Error("invalid id accepted")
		}
	}
	for _, prompt := range []string{" ", "\x00", "\xff", strings.Repeat("a", 16385)} {
		if _, _, err := j.Create(ctx, "key", prompt); err == nil {
			t.Error("invalid prompt accepted")
		}
	}
	if _, _, err := j.Create(ctx, "bad key", "prompt"); err == nil {
		t.Error("invalid key accepted")
	}
	if _, err := j.Events(ctx, "j", -1); err == nil {
		t.Error("negative cursor accepted")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := j.Get(cancelled, "j"); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled request %v", err)
	}
}
