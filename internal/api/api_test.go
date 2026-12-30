package api_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/fleet/internal/api"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/fleet/internal/manager"
	"github.com/luminyra/seal"
	"github.com/luminyra/ward/authz"
	ward "github.com/luminyra/ward/sdk/go"
)

func fixture(t *testing.T, start core.Start) (*api.Server, http.Handler) {
	t.Helper()
	m, err := manager.New(t.TempDir(), start)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
	root, err := api.Directory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := &api.Server{Manager: m, Root: root, Token: "local-test", Models: []string{"anthropic/test"}}
	return s, s.Handler()
}

func call(t *testing.T, h http.Handler, method, path, body string, status int) string {
	t.Helper()
	w := httptest.NewRecorder()
	r := httptest.NewRequest(method, "/api/"+path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer local-test")
	h.ServeHTTP(w, r)
	if w.Code != status {
		t.Fatalf("%s %s: got %d, want %d: %s", method, path, w.Code, status, w.Body)
	}
	return w.Body.String()
}
func config(name, dir, model string) string {
	b, _ := json.Marshal(core.Config{Name: name, Workspace: dir, Model: model})
	return string(b)
}

// After losing the database this process still holds its agents. Operators must
// be able to stop them, and nothing else.
func TestStopWithoutOwnership(t *testing.T) {
	t.Parallel()
	exit, aborted := make(chan error, 1), make(chan struct{}, 1)
	s, _ := fixture(t, func(_ string, _ core.Config, emit func(core.Event)) (core.Process, error) {
		emit(core.Event{Type: "ready", Session: "s"})
		return &held{exit, aborted}, nil
	})
	var available atomic.Bool
	available.Store(true)
	s.WriteAvailable = available.Load
	h := s.Handler()
	var a core.Agent
	if err := json.Unmarshal([]byte(call(t, h, "POST", "agents", config("held", s.Root, s.Models[0]), http.StatusCreated)), &a); err != nil {
		t.Fatal(err)
	}
	path := "agents/" + a.ID
	call(t, h, "POST", path+"/start", "", http.StatusNoContent)
	call(t, h, "POST", path+"/prompt", `{"text":"work"}`, http.StatusNoContent)
	available.Store(false)
	for _, action := range []string{"start", "restart", "prompt", "stop/more", "unknown"} {
		call(t, h, "POST", path+"/"+action, `{"text":"work"}`, http.StatusServiceUnavailable)
	}
	call(t, h, "DELETE", path, "", http.StatusServiceUnavailable)
	call(t, h, "POST", "nodes/stop/pause", "{}", http.StatusServiceUnavailable)
	call(t, h, "POST", path+"/abort", "", http.StatusNoContent)
	<-aborted
	call(t, h, "POST", path+"/stop", "", http.StatusNoContent)
	if err := json.Unmarshal([]byte(call(t, h, "GET", path, "", http.StatusOK)), &a); err != nil || a.Status != "stopped" {
		t.Fatal(a.Status, err)
	}
	call(t, h, "POST", path+"/stop", "", http.StatusConflict)
}

type held struct {
	exit    chan error
	aborted chan struct{}
}

func (p *held) PID() int                     { return 7 }
func (p *held) Prompt(string) error          { return nil }
func (p *held) Abort() error                 { p.aborted <- struct{}{}; return nil }
func (p *held) Stop() error                  { p.exit <- nil; return nil }
func (p *held) Wait() error                  { return <-p.exit }
func (p *held) Sample() (core.Sample, error) { return core.Sample{}, http.ErrNotSupported }

func TestUnavailableControlPlane(t *testing.T) {
	t.Parallel()
	s, _ := fixture(t, nil)
	state := agent.ControlPlane{Mode: "unavailable", Reason: "lost coordinator lock"}
	s.ControlPlane = func() agent.ControlPlane { return state }
	s.WriteAvailable = func() bool { return false }
	h := s.Handler()
	var info struct{ ControlPlane *agent.ControlPlane }
	body := call(t, h, "GET", "info", "", http.StatusOK)
	if err := json.Unmarshal([]byte(body), &info); err != nil || info.ControlPlane == nil || *info.ControlPlane != state {
		t.Fatalf("control plane status: %s (%v)", body, err)
	}
	call(t, h, "POST", "agents", config("blocked", s.Root, s.Models[0]), http.StatusServiceUnavailable)
	if got := strings.TrimSpace(call(t, h, "GET", "agents", "", http.StatusOK)); got != "[]" {
		t.Fatalf("unexpected agents after rejected write: %s", got)
	}
}

func TestAPI(t *testing.T) {
	t.Parallel()
	s, h := fixture(t, nil)
	for _, path := range []string{"agents", "info", "metrics", "tasks", "audit"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/api/"+path, nil))
		if w.Code != 401 || strings.Contains(w.Body.String(), s.Root) {
			t.Fatal("unauthorized response", w)
		}
	}
	link := filepath.Join(s.Root, "outside")
	if err := os.Symlink(t.TempDir(), link); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, body string }{
		{"unknown field", `{"command":"bash"}`}, {"escape", config("a", link, s.Models[0])}, {"bad model", config("a", s.Root, "elsewhere")}, {"empty name", config(" ", s.Root, s.Models[0])}, {"oversize", strings.Repeat(" ", 65536) + "{}"}, {"trailing", config("a", s.Root, s.Models[0]) + "{}"},
	} {
		t.Run(tc.name, func(t *testing.T) { call(t, h, "POST", "agents", tc.body, 400) })
	}
	if strings.TrimSpace(call(t, h, "GET", "agents", "", 200)) != "[]" {
		t.Fatal("expected empty list")
	}
	var a core.Agent
	if err := json.Unmarshal([]byte(call(t, h, "POST", "agents", config("one", s.Root, s.Models[0]), 201)), &a); err != nil || a.ID == "" {
		t.Fatal(err)
	}
	path := "agents/" + a.ID
	call(t, h, "POST", path+"/prompt", `{"text":"test"}`, 409)
	call(t, h, "POST", path+"/exec", "", 404)
	call(t, h, "PUT", path, config("two", s.Root, s.Models[0]), 200)
	if !strings.Contains(call(t, h, "GET", path, "", 200), `"name":"two"`) {
		t.Fatal("edit lost")
	}
	call(t, h, "DELETE", path, "", 204)
	call(t, h, "GET", path, "", 404)
}

func TestWard(t *testing.T) {
	t.Parallel()
	key, err := seal.GenerateKey("ES256")
	if err != nil {
		t.Fatal(err)
	}
	keys, err := seal.NewKeyRing(key)
	if err != nil {
		t.Fatal(err)
	}
	issuer := httptest.NewServer(keys.Handler(time.Minute))
	defer issuer.Close()
	signer, err := seal.NewSigner(seal.SignerConfig{Issuer: issuer.URL, Keys: keys, Type: seal.AccessTokenType})
	if err != nil {
		t.Fatal(err)
	}
	s, h := fixture(t, nil)
	s.Token = ""
	s.Ward, err = ward.NewVerifier(ward.VerifierConfig{Issuer: issuer.URL, Apps: []string{"deck"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, sub, app, role string
		status               int
	}{
		{"operator", "user", "deck", "fleet_admin", 200}, {"member", "user", "deck", "member", 403},
		{"machine", "machine_bot", "deck", "fleet_admin", 403}, {"wrong audience", "user", "other", "fleet_admin", 401},
	} {
		t.Run(tc.name, func(t *testing.T) {
			token, err := signer.Sign(t.Context(), seal.Token{Subject: tc.sub, Audience: []string{tc.app}, Extra: map[string]any{"roles": []string{tc.role}}})
			if err != nil {
				t.Fatal(err)
			}
			for _, path := range []string{"/api/info", "/api/tasks", "/api/audit"} {
				r := httptest.NewRequest("GET", path, nil)
				r.Header.Set("Authorization", "Bearer "+token)
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				if w.Code != tc.status {
					t.Fatalf("%s: got %d, want %d", path, w.Code, tc.status)
				}
			}
		})
	}
	token, err := signer.Sign(t.Context(), seal.Token{Subject: "user", Audience: []string{"deck"}, Extra: map[string]any{"roles": []string{"fleet_admin"}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, role     string
		upstream, want int
	}{
		{"current", "fleet_admin", 200, 200}, {"revoked", "member", 200, 403}, {"disabled", "", 403, 403}, {"offline", "", 503, 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != authz.Prefix+"principals" || r.Header.Get("Authorization") != "Bearer "+token {
					t.Error("wrong directory request")
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.upstream)
				_ = json.NewEncoder(w).Encode(authz.Principals{Caller: authz.Principal{ID: "user", App: "deck", Kind: authz.KindUser, Active: true, Roles: []string{tc.role}}})
			}))
			defer srv.Close()
			s.Authz, err = authz.NewClient(srv.URL)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest("GET", "/api/info", nil)
			r.Header.Set("Authorization", "Bearer "+token)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.want {
				t.Fatalf("got %d want %d", w.Code, tc.want)
			}
		})
	}

}

func TestPlacement(t *testing.T) {
	t.Parallel()
	s, h := fixture(t, nil)
	s.Templates = []string{"local-only"}
	s.Nodes = func() []core.Node {
		return []core.Node{{ID: "west", Models: s.Models, Online: true, Templates: []string{"shell"}, Capacity: 2}}
	}
	for _, tc := range []struct {
		name, node, template, workspace string
		status                          int
	}{
		{"sandbox local", "", "local-only", "/work", 201},
		{"relative remote", "west", "", "project", 201},
		{"auto sandbox", "auto", "shell", "/work", 201},
		{"outside remote", "west", "", "../project", 400},
		{"remote absolute", "west", "", s.Root, 400},
		{"sandbox host path", "west", "shell", s.Root, 400},
		{"unknown", "missing", "", ".", 400},
		{"disallowed template", "west", "local-only", "/work", 400},
		{"no fallback", "", "shell", "/work", 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, _ := json.Marshal(core.Config{Name: "test", Model: s.Models[0], Node: tc.node, Template: tc.template, Workspace: tc.workspace})
			call(t, h, "POST", "agents", string(body), tc.status)
		})
	}
	for _, want := range []string{`fleet_node_online{node="west"} 1`, `fleet_node_capacity{node="west"} 2`} {
		if !strings.Contains(call(t, h, "GET", "metrics", "", 200), want) {
			t.Fatal("missing metric", want)
		}
	}
}

func TestBerthMachine(t *testing.T) {
	t.Parallel()
	s, h := fixture(t, nil)
	const id = "machine_0190a1b2-0000-7000-8000-0000000000a1"
	for _, value := range []string{"machine_", "machine_secret", id + "/other", id} {
		b, _ := json.Marshal(core.Config{Name: "test", Workspace: s.Root, Model: s.Models[0], BerthMachineID: value})
		if value != id {
			call(t, h, "POST", "agents", string(b), 400)
			continue
		}
		var agent core.Agent
		if err := json.Unmarshal([]byte(call(t, h, "POST", "agents", string(b), 201)), &agent); err != nil || agent.BerthMachineID != id {
			t.Fatalf("machine ID did not round-trip: %v %+v", err, agent)
		}
		call(t, h, "POST", "agents", string(b), 409)
		call(t, h, "PUT", "agents/"+agent.ID, string(b), 200)
	}
}
