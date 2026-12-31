package jobs

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/fleet/internal/core"
)

var (
	keyA = strings.Repeat("a", 32)
	keyB = strings.Repeat("b", 32)
	keyC = strings.Repeat("c", 32)
)

const submit = `{"requestKey":"job-1","prompt":"private question"}`

func config(t *testing.T, start core.Start) Config {
	t.Helper()
	grants := []grant{
		{App: "alpha", Subject: "alice", Token: keyA, Model: "model", Template: "sandbox"},
		{App: "beta", Subject: "alice", Token: keyB, Model: "model", Template: "sandbox"},
		{App: "alpha", Subject: "bob", Token: keyC, Model: "model", Template: "sandbox"},
	}
	b, err := json.Marshal(grants)
	if err != nil {
		t.Fatal(err)
	}
	return Config{Dir: t.TempDir(), Grants: string(b), Capacity: 1, Start: start, Validate: func(c core.Config) error {
		if c.Model != "model" || c.Template != "sandbox" {
			return errors.New("denied")
		}
		return nil
	}}
}

func open(t *testing.T, cfg Config) *Service {
	t.Helper()
	s, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func call(h http.Handler, method, path, key, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/v1/jobs"+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func expect(t *testing.T, w *httptest.ResponseRecorder, code int) job {
	t.Helper()
	if w.Code != code {
		t.Fatalf("HTTP %d, want %d", w.Code, code)
	}
	var j job
	if code < 300 {
		if err := json.Unmarshal(w.Body.Bytes(), &j); err != nil || j.ID == "" {
			t.Fatal("missing job")
		}
	}
	return j
}

func waitFor(t *testing.T, h http.Handler, key, id, status string) job {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		j := expect(t, call(h, "GET", "/"+id, key, ""), 200)
		if j.Status == status {
			return j
		}
		if time.Now().After(deadline) {
			t.Fatalf("job remained %s, want %s", j.Status, status)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type fake struct {
	core.Process
	emit    func(core.Event)
	exit    chan struct{}
	release bool
}

func (p *fake) Wait() error  { <-p.exit; return nil }
func (p *fake) Abort() error { p.emit(core.Event{Type: "run.aborted"}); return nil }
func (p *fake) Stop() error {
	if p.release {
		p.emit(core.Event{Type: "sandbox.released"})
	}
	close(p.exit)
	return nil
}
func (p *fake) Prompt(text string) error {
	if text != "block" {
		p.emit(core.Event{Type: "assistant.message", Text: "answer"})
		p.emit(core.Event{Type: "run.completed", Input: 10, Output: 2})
	}
	return nil
}
func runner(t *testing.T, n *atomic.Int32, release bool) core.Start {
	t.Helper()
	return func(id string, c core.Config, emit func(core.Event)) (core.Process, error) {
		n.Add(1)
		want := core.Config{Name: "job", Workspace: "/work", Model: "model", Template: "sandbox"}
		if c != want || !strings.HasPrefix(id, "job-") {
			t.Error("unexpected job config")
		}
		emit(core.Event{Type: "sandbox.created"})
		emit(core.Event{Type: "ready"})
		return &fake{emit: emit, exit: make(chan struct{}), release: release}, nil
	}
}

func TestScopeAndRetries(t *testing.T) {
	t.Parallel()
	var starts atomic.Int32
	cfg := config(t, runner(t, &starts, true))
	s := open(t, cfg)
	h := s.Handler()
	expect(t, call(h, "POST", "", "wrong", submit), 401)
	for _, body := range []string{
		`{"requestKey":"x","prompt":"x","workspace":"/tmp"}`,
		`{"requestKey":"x","prompt":"x","app":"beta"}`,
		`{"requestKey":"x","prompt":"x","model":"other"}`,
		`{"requestKey":"x","prompt":"x","prompt":"y"}`,
		`{"requestKey":"../admin","prompt":"x"}`,
		`{"requestKey":"x","prompt":"   "}`,
	} {
		expect(t, call(h, "POST", "", keyA, body), 400)
	}
	var responses [16]*httptest.ResponseRecorder
	var wg sync.WaitGroup
	for i := range responses {
		wg.Go(func() { responses[i] = call(h, "POST", "", keyA, submit) })
	}
	wg.Wait()
	id := ""
	created := 0
	for _, w := range responses {
		if w.Code == 202 {
			created++
		} else if w.Code != 200 {
			t.Fatalf("unexpected response %d", w.Code)
		}
		j := expect(t, w, w.Code)
		if id != "" && id != j.ID {
			t.Fatal("retry changed job ID")
		}
		id = j.ID
	}
	j := waitFor(t, h, keyA, id, "succeeded")
	if starts.Load() != 1 || created != 1 || j.Result != "answer" || j.Input != 10 || j.Output != 2 {
		t.Fatal("bad job result or repeated launch")
	}
	expect(t, call(h, "POST", "", keyA, strings.ReplaceAll(submit, "question", "other")), 409)
	for _, other := range []string{keyB, keyC} {
		expect(t, call(h, "GET", "/"+id, other, ""), 404)
		expect(t, call(h, "GET", "/"+id+"/events", other, ""), 404)
		expect(t, call(h, "DELETE", "/"+id, other, ""), 404)
		next := expect(t, call(h, "POST", "", other, submit), 202)
		if next.ID == id {
			t.Fatal("job identity leaked")
		}
		waitFor(t, h, other, next.ID, "succeeded")
	}
	s.Close()
	replay := expect(t, call(open(t, cfg).Handler(), "POST", "", keyA, submit), 200)
	if replay != j || starts.Load() != 3 {
		t.Fatal("restart replayed a terminal job")
	}
	data, err := os.ReadFile(filepath.Join(s.dir, id+".json"))
	if err != nil || strings.Contains(string(data), "private question") || strings.Contains(string(data), keyA) {
		t.Fatal("record missing or leaked input")
	}
}

// The ID goes to the child and into the fingerprint, never into the record.
func TestUser(t *testing.T) {
	t.Parallel()
	users := make(chan string, 4)
	fakes := runner(t, new(atomic.Int32), true)
	cfg := config(t, func(id string, c core.Config, emit func(core.Event)) (core.Process, error) {
		users <- c.User
		c.User = ""
		return fakes(id, c, emit)
	})
	s := open(t, cfg)
	h := s.Handler()
	for _, user := range []string{`""`, `" "`, `"a b"`, `"a\r\nX-Other: 1"`, `"用户"`, `1`, `["usr_1"]`, `"` + strings.Repeat("a", 129) + `"`} {
		expect(t, call(h, "POST", "", keyA, `{"requestKey":"job-1","prompt":"x","user":`+user+`}`), 400)
	}
	for _, extra := range []string{`"headers":{"X-Weir-End-User":"b"}`, `"apiKey":"k"`, `"baseUrl":"http://127.0.0.1:1"`} {
		expect(t, call(h, "POST", "", keyA, `{"requestKey":"job-1","prompt":"x","user":"usr_1",`+extra+`}`), 400)
	}
	named := func(user string) string {
		return strings.Replace(submit, "{", `{"user":"`+user+`",`, 1)
	}
	j := expect(t, call(h, "POST", "", keyA, named("usr_1")), 202)
	waitFor(t, h, keyA, j.ID, "succeeded")
	if got := <-users; got != "usr_1" {
		t.Fatalf("child got user %q", got)
	}
	if again := expect(t, call(h, "POST", "", keyA, named("usr_1")), 200); again.ID != j.ID {
		t.Fatal("retry changed job ID")
	}
	expect(t, call(h, "POST", "", keyA, named("usr_2")), 409)
	expect(t, call(h, "POST", "", keyA, submit), 409)
	data, err := os.ReadFile(filepath.Join(s.dir, j.ID+".json"))
	if err != nil || strings.Contains(string(data), "usr_1") {
		t.Fatal("record missing or names the user")
	}
}

func TestCancelAndCapacity(t *testing.T) {
	t.Parallel()
	var starts atomic.Int32
	h := open(t, config(t, runner(t, &starts, true))).Handler()
	body := `{"requestKey":"busy","prompt":"block"}`
	j := expect(t, call(h, "POST", "", keyA, body), 202)
	waitFor(t, h, keyA, j.ID, "running")
	expect(t, call(h, "POST", "", keyB, submit), 429)
	expect(t, call(h, "DELETE", "/"+j.ID, keyB, ""), 404)
	expect(t, call(h, "DELETE", "/"+j.ID, keyA, ""), 202)
	done := waitFor(t, h, keyA, j.ID, "cancelled")
	if done.Version != 4 || done.Result != "" {
		t.Fatal("missing cancellation acknowledgement")
	}
	expect(t, call(h, "DELETE", "/"+j.ID, keyA, ""), 200)
	expect(t, call(h, "GET", "/"+j.ID+"/events?after=-1", keyA, ""), 400)
	page := call(h, "GET", "/"+j.ID+"/events?after=2", keyA, "")
	var got struct{ Events []event }
	if json.Unmarshal(page.Body.Bytes(), &got) != nil || len(got.Events) != 2 ||
		got.Events[0].Status != "cancel_requested" || got.Events[1].Status != "cancelled" {
		t.Fatal("invalid cursor")
	}
}

func TestNoReplayAfterInterruption(t *testing.T) {
	t.Parallel()
	var n atomic.Int32
	cfg := config(t, runner(t, &n, false))
	s := open(t, cfg)
	h := s.Handler()
	j := expect(t, call(h, "POST", "", keyA, submit), 202)
	waitFor(t, h, keyA, j.ID, "unknown") // release was not confirmed
	s.Close()
	raw, err := os.ReadFile(filepath.Join(s.dir, j.ID+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var rec record
	if err = json.Unmarshal(raw, &rec); err != nil {
		t.Fatal(err)
	}
	// Model a crash just after writing the running transition.
	rec.Events = rec.Events[:1]
	rec.Job = job{ID: j.ID, Version: 1}
	if err = s.save(&rec, "running"); err != nil {
		t.Fatal(err)
	}
	h = open(t, cfg).Handler()
	if restored := expect(t, call(h, "POST", "", keyA, submit), 200); restored.Status != "unknown" || n.Load() != 1 {
		t.Fatal("replayed uncertain execution")
	}
	if err = os.WriteFile(filepath.Join(s.dir, j.ID+".json"), []byte("incomplete"), 0600); err != nil {
		t.Fatal(err)
	}
	expect(t, call(h, "POST", "", keyA, submit), 503)
	if n.Load() != 1 {
		t.Fatal("replayed damaged record")
	}
}

func TestInvalidGrants(t *testing.T) {
	t.Parallel()
	cfg := config(t, runner(t, new(atomic.Int32), true))
	for i, value := range []string{
		"[]", strings.Replace(cfg.Grants, keyB, keyA, 1),
		strings.Replace(cfg.Grants, "sandbox", "", 1),
		strings.Replace(cfg.Grants, "sandbox", "another", 1),
		strings.Replace(cfg.Grants, keyA, "short", 1), cfg.Grants,
	} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			bad := cfg
			bad.Grants = value
			if value == cfg.Grants {
				bad.Reserved = []string{keyA}
			}
			if _, err := Open(bad); err == nil || strings.Contains(err.Error(), keyA) {
				t.Fatal("invalid grant accepted or disclosed")
			}
		})
	}
}

func TestScopeCapacity(t *testing.T) {
	t.Parallel()
	var starts atomic.Int32
	cfg := config(t, runner(t, &starts, true))
	cfg.Capacity = 2
	cfg.Grants = strings.ReplaceAll(cfg.Grants, `"template":"sandbox"`, `"template":"sandbox","maxConcurrent":1`)
	h := open(t, cfg).Handler()
	a := expect(t, call(h, "POST", "", keyA, `{"requestKey":"one","prompt":"block"}`), 202)
	waitFor(t, h, keyA, a.ID, "running")
	expect(t, call(h, "POST", "", keyA, submit), 429)
	b := expect(t, call(h, "POST", "", keyB, submit), 202)
	waitFor(t, h, keyB, b.ID, "succeeded")
	expect(t, call(h, "DELETE", "/"+a.ID, keyA, ""), 202)
	waitFor(t, h, keyA, a.ID, "cancelled")
	a = expect(t, call(h, "POST", "", keyA, submit), 202)
	waitFor(t, h, keyA, a.ID, "succeeded")
}

func TestUnconfirmedLeaseCreation(t *testing.T) {
	t.Parallel()
	cfg := config(t, func(_ string, _ core.Config, emit func(core.Event)) (core.Process, error) {
		emit(core.Event{Type: "sandbox.creating"})
		exit := make(chan struct{})
		close(exit)
		return stoppedProcess{done: exit}, nil
	})
	h := open(t, cfg).Handler()
	j := expect(t, call(h, "POST", "", keyA, submit), 202)
	waitFor(t, h, keyA, j.ID, "unknown")
}

type stoppedProcess struct {
	core.Process
	done <-chan struct{}
}

func (p stoppedProcess) Wait() error { <-p.done; return nil }
func (p stoppedProcess) Stop() error { return nil }
