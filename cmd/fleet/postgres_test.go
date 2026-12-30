//go:build integration

package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/cask/casktest"
	"github.com/luminyra/fleet/internal/api"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/manager"
)

// Use a disposable PostgreSQL database, never one shared by a running hub.
func TestPostgresLocal(t *testing.T) {
	dsn := os.Getenv("FLEET_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set FLEET_TEST_DATABASE_URL to a disposable PostgreSQL database")
	}
	dsn = casktest.URL(t, "FLEET_TEST_DATABASE_URL")
	var s api.Server
	mux := http.NewServeMux()
	hub, err := openHub(t.Context(), config{DatabaseURL: dsn}, &s, mux)
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	if s.Storage != "postgres" || s.Nodes != nil || !hub.Healthy(t.Context()) {
		t.Fatal("expected a healthy local PostgreSQL coordinator")
	}
	_, pattern := mux.Handler(httptest.NewRequest("POST", "/crew/v1/exchange", nil))
	if pattern != "" {
		t.Fatal("enabled worker endpoint without a worker configuration")
	}
	s.Manager, err = manager.Open(t.Context(), t.TempDir(), nil, hub)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Manager.Close()
	s.Models = []string{"anthropic/test"}
	if err := s.Validate(core.Config{Name: "remote", Model: s.Models[0], Node: "auto", Workspace: "."}); err == nil {
		t.Fatal("remote placement accepted without workers")
	}
}

// TestMain lets a test run this binary as Fleet itself.
func TestMain(m *testing.M) {
	if os.Getenv("FLEET_TEST_MAIN") == "1" {
		main()
		return
	}
	os.Exit(m.Run())
}

type output struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) { o.mu.Lock(); defer o.mu.Unlock(); return o.b.Write(p) }
func (o *output) String() string              { o.mu.Lock(); defer o.mu.Unlock(); return o.b.String() }

// A coordinator that loses its lock stops its agents and fails. The next one
// has a higher epoch and starts them again, once the first must be gone.
func TestPostgresLockLoss(t *testing.T) {
	if os.Getenv("FLEET_TEST_DATABASE_URL") == "" {
		t.Skip("set FLEET_TEST_DATABASE_URL to a disposable PostgreSQL database")
	}
	dsn := casktest.URL(t, "FLEET_TEST_DATABASE_URL")
	root, err := api.Directory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("a", 32)
	data := filepath.Join(t.TempDir(), "state")
	launch := func() (*exec.Cmd, string, *output) {
		t.Helper()
		cmd := exec.Command(os.Args[0], "-runtime", "shared", "-root", root, "-data", data, "-models", "anthropic/test", "-listen", "127.0.0.1:0")
		cmd.Env = append(os.Environ(), "FLEET_TEST_MAIN=1", "FLEET_TOKEN="+token, "FLEET_DATABASE_URL="+dsn,
			`FLEET_WORKERS={"east":"`+strings.Repeat("e", 32)+`"}`, "ANTHROPIC_API_KEY=unused")
		log := new(output)
		cmd.Stderr = log
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
		for until := time.Now().Add(20 * time.Second); time.Now().Before(until); time.Sleep(50 * time.Millisecond) {
			if origin := regexp.MustCompile(`http://127\.0\.0\.1:\d+`).FindString(log.String()); origin != "" {
				return cmd, origin + "/api/", log
			}
		}
		t.Fatalf("Fleet did not start: %s", log)
		return nil, "", nil
	}
	call := func(method, url, body string, out any) {
		t.Helper()
		req, err := http.NewRequest(method, url, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode >= 300 {
			t.Fatalf("%s %s: %d %s %v", method, url, res.StatusCode, data, err)
		}
		if out != nil {
			if err := json.Unmarshal(data, out); err != nil {
				t.Fatal(err)
			}
		}
	}
	type state struct {
		ControlPlane struct {
			Epoch uint64
			Mode  string
		}
	}
	first, origin, log := launch()
	var before, after state
	call("GET", origin+"info", "", &before)
	var agent core.Agent
	call("POST", origin+"agents", `{"name":"local","model":"anthropic/test","workspace":"`+root+`"}`, &agent)
	call("POST", origin+"agents/"+agent.ID+"/start", "", nil)
	call("GET", origin+"agents/"+agent.ID, "", &agent)
	if agent.Status != "running" || before.ControlPlane.Epoch == 0 {
		t.Fatalf("%+v %+v", agent, before)
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var killed bool
	if err := db.QueryRow(`SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype='advisory' AND granted AND objsubid=1
		AND (classid::bigint << 32 | objid::bigint) = hashtextextended('luminyra.fleet.crew',0)`).Scan(&killed); err != nil || !killed {
		t.Fatal("could not end the lock session", err)
	}
	exited := make(chan error, 1)
	go func() { exited <- first.Wait() }()
	select {
	case <-exited:
	case <-time.After(20 * time.Second):
		t.Fatalf("Fleet kept running without its lock: %s", log)
	}
	if code := first.ProcessState.ExitCode(); code != 1 || !strings.Contains(log.String(), "lost the PostgreSQL ownership lock") {
		t.Fatalf("exit status %d: %s", code, log)
	}

	_, origin, _ = launch()
	call("GET", origin+"info", "", &after)
	if after.ControlPlane.Epoch <= before.ControlPlane.Epoch || after.ControlPlane.Mode != "leader" {
		t.Fatalf("epoch %d after %d", after.ControlPlane.Epoch, before.ControlPlane.Epoch)
	}
	call("GET", origin+"agents/"+agent.ID, "", &agent)
	if agent.Status != "stopped" || agent.Recovery == nil {
		t.Fatalf("restarted before the previous coordinator had time to stop: %+v", agent)
	}
	for until := time.Now().Add(45 * time.Second); agent.Status != "running"; time.Sleep(250 * time.Millisecond) {
		if time.Now().After(until) {
			t.Fatalf("not started again: %+v %+v", agent, agent.Recovery)
		}
		call("GET", origin+"agents/"+agent.ID, "", &agent)
	}
}
