package cluster

import (
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/cask/casktest"
	"github.com/luminyra/fleet/internal/core"
)

// TestSharedLoad uses a single Hub. FLEET_LOAD_WORKERS sets the worker count,
// FLEET_LOAD_AGENTS sets agents per worker, and FLEET_LOAD_MAX_RUNS is global.
// FLEET_LOAD_PHASES selects warm, burst, warm,burst (default), or idle only.
func TestSharedLoad(t *testing.T) {
	binary := os.Getenv("FLEET_LOAD_BINARY")
	if binary == "" {
		t.Skip("set FLEET_LOAD_BINARY to a built Fleet executable")
	}
	count := loadSize(t, "FLEET_LOAD_WORKERS", 1, 50)
	capacity := loadSize(t, "FLEET_LOAD_AGENTS", 1000, 1024)
	defaultRuns := 32
	if count > defaultRuns {
		defaultRuns = 100
	}
	maxRuns := loadSize(t, "FLEET_LOAD_MAX_RUNS", defaultRuns, 256)
	if maxRuns < count {
		t.Fatal("FLEET_LOAD_MAX_RUNS must provide at least one slot per worker")
	}
	var phases []string
	switch phase := os.Getenv("FLEET_LOAD_PHASES"); phase {
	case "", "warm,burst":
		phases = []string{"warm", "burst"}
	case "warm", "burst":
		phases = []string{phase}
	case "idle":
		// Measure registration, idle resources and teardown without prompts.
	default:
		t.Fatalf("invalid FLEET_LOAD_PHASES %q", phase)
	}
	const delay = 100 * time.Millisecond
	// Allow four times the model queue duration on the least provisioned worker.
	slots := maxRuns / count
	wait := max(120*time.Second, 4*delay*time.Duration((capacity+slots-1)/slots))
	n := capacity * count
	inflight := loadSize(t, "FLEET_LOAD_INFLIGHT", n, n)
	t.Logf("workers=%d capacity=%d agents=%d max-runs=%d phases=%v prompt-timeout=%v", count, capacity, n, maxRuns, phases, wait)
	var calls, active, peak atomic.Int64
	answer := strings.Repeat("y", 1024)
	mock := loadModelServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Messages []json.RawMessage }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		want := 1
		if calls.Load() >= int64(n) {
			want = 3
		}
		if len(req.Messages) != want {
			t.Errorf("history length %d, want %d", len(req.Messages), want)
			w.WriteHeader(400)
			return
		}
		calls.Add(1)
		a := active.Add(1)
		defer active.Add(-1)
		for old := peak.Load(); a > old && !peak.CompareAndSwap(old, a); old = peak.Load() {
		}
		time.Sleep(delay)
		w.Header().Set("Content-Type", "text/event-stream")
		send := func(kind, fields string) { fmt.Fprintf(w, "event: %s\ndata: {\"type\":%q%s}\n\n", kind, kind, fields) }
		send("message_start", `,"message":{"id":"msg","role":"assistant","type":"message","model":"test","content":[],"usage":{"input_tokens":8}}`)
		send("content_block_start", `,"index":0,"content_block":{"type":"text","text":""}`)
		send("content_block_delta", `,"index":0,"delta":{"type":"text_delta","text":"`+answer+`"}`)
		send("content_block_stop", `,"index":0`)
		send("message_delta", `,"delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":12}`)
		send("message_stop", "")
	}))
	defer mock.Close()
	tokens := make(map[string]string, count)
	nodes := make([]string, count)
	roots := make([]string, count)
	pids := make([]int, count)
	for i := range count {
		nodes[i] = fmt.Sprintf("worker-%02d", i)
		tokens[nodes[i]] = fmt.Sprintf("load-test-worker-%032d", i)
	}
	var h *Hub
	var err error
	if os.Getenv("FLEET_LOAD_POSTGRES") == "1" {
		t.Log("Crew and Tide storage: isolated PostgreSQL schema")
		h, err = NewPostgres(t.Context(), tokens, casktest.URL(t, "FLEET_TEST_DATABASE_URL"))
	} else {
		h, err = New(tokens)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	// Multiplex long polls over one HTTPS endpoint, even on hosts with
	// fewer ephemeral ports than agents. Trust the fixture only in children.
	handler := http.StripPrefix("/crew", h)
	var streams atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 {
			streams.Add(1)
		}
		handler.ServeHTTP(w, r)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()
	cert := filepath.Join(t.TempDir(), "hub.pem")
	if err := os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	defer func() { t.Logf("HTTP/2 requests=%d", streams.Load()) }()
	modelURL, modelKey := loadModelEndpoint(t, mock.URL)
	for i, node := range nodes {
		roots[i] = t.TempDir()
		runs := (i+1)*maxRuns/count - i*maxRuns/count
		cmd := exec.Command("taskset", "-c", "0-3", binary, "-runtime", "shared", "-worker", srv.URL+"/crew",
			"-capacity", strconv.Itoa(capacity), "-max-runs", strconv.Itoa(runs), "-root", roots[i],
			"-data", filepath.Join(t.TempDir(), "state"), "-models", "anthropic/test")
		cmd.Env = []string{"SSL_CERT_FILE=" + cert, "PATH=" + os.Getenv("PATH"), "GOMAXPROCS=4", "GOMEMLIMIT=12GiB", "FLEET_WORKER_TOKEN=" + tokens[node], "ANTHROPIC_API_KEY=" + modelKey, "ANTHROPIC_BASE_URL=" + modelURL}
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := cmd.Process.Kill(); err != nil {
				t.Error(err)
			}
			_ = cmd.Wait() // A killed worker exits with a non-zero status.
		}()
		pids[i] = cmd.Process.Pid
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if registered := h.Nodes(); len(registered) == count && !slices.ContainsFunc(registered, func(n core.Node) bool { return !n.Online }) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("worker offline")
		}
	}
	memory := func(stage string) {
		var pss, hwm int
		for _, pid := range pids {
			pss += loadMemory(t, pid, "smaps_rollup", "Pss:")
			hwm += loadMemory(t, pid, "status", "VmHWM:")
		}
		t.Logf("%s Pss: %d kB sum VmHWM: %d kB hub+fixture Pss: %d kB", stage, pss, hwm, loadMemory(t, os.Getpid(), "smaps_rollup", "Pss:"))
	}
	memory("base")
	procs := make([]core.Process, n)
	events := make([]chan core.Event, n)
	batch := func(label string, parallel int, fn func(int) error) {
		start := time.Now()
		var wg sync.WaitGroup
		sem := make(chan struct{}, parallel)
		elapsed := make([]time.Duration, n)
		launched := 0
		var once sync.Once
		for i := range n {
			sem <- struct{}{}
			if t.Failed() {
				break
			}
			launched++
			wg.Go(func() {
				defer func() { <-sem }()
				begin := time.Now()
				if err := fn(i); err != nil {
					elapsed[i] = -1
					once.Do(func() { t.Errorf("%s agent %d: %v", label, i, err) })
					return
				}
				elapsed[i] = time.Since(begin)
			})
		}
		wg.Wait()
		total := time.Since(start)
		elapsed = slices.DeleteFunc(elapsed[:launched], func(d time.Duration) bool { return d < 0 })
		slices.Sort(elapsed)
		success := len(elapsed)
		t.Logf("%s concurrency=%d total=%v success=%d failed=%d skipped=%d rate=%.1f/s calls=%d peak=%d", label, parallel, total, success, launched-success, n-launched, float64(success)/total.Seconds(), calls.Load(), peak.Load())
		if success > 0 {
			t.Logf("%s p50=%v p95=%v max=%v", label, elapsed[(success-1)/2], elapsed[(success*95-1)/100], elapsed[success-1])
		}
		memory(label)
		if t.Failed() {
			t.FailNow()
		}
	}
	batch("open", min(n, 32), func(i int) error {
		id := fmt.Sprintf("agent-%04d", i)
		if err := os.Mkdir(filepath.Join(roots[i%count], id), 0700); err != nil {
			return err
		}
		ch := make(chan core.Event, 16)
		events[i] = ch
		p, err := h.Start(id, core.Config{Name: id, Workspace: id, Node: nodes[i%count], Model: "anthropic/test"}, func(e core.Event) {
			switch e.Type {
			case "assistant.message", "run.completed", "run.failed", "run.aborted":
				ch <- e
			}
		})
		if err != nil {
			return err
		}
		if p.PID() != pids[i%count] {
			return fmt.Errorf("unexpected PID %d", p.PID())
		}
		procs[i] = p
		return nil
	})
	hz, err := exec.Command("getconf", "CLK_TCK").Output()
	if err != nil {
		t.Fatal(err)
	}
	ticks, err := strconv.ParseFloat(strings.TrimSpace(string(hz)), 64)
	if err != nil {
		t.Fatal(err)
	}
	cpu := func() float64 {
		var sum float64
		for _, pid := range pids {
			data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
			if err != nil {
				t.Fatal(err)
			}
			fields := strings.Fields(string(data))
			for _, v := range fields[13:15] {
				value, err := strconv.ParseFloat(v, 64)
				if err != nil {
					t.Fatal(err)
				}
				sum += value
			}
		}
		return sum / ticks
	}
	begin, at := cpu(), time.Now()
	time.Sleep(16 * time.Second)
	t.Logf("idle avg %.3f cores", (cpu()-begin)/time.Since(at).Seconds())
	memory("idle")
	for round, phase := range phases {
		limit := n
		var gate chan struct{}
		if phase == "warm" {
			limit = min(n, 64)
		} else if inflight < n {
			t.Logf("burst in-flight limit=%d (latency includes admission)", inflight)
			gate = make(chan struct{}, inflight)
		}
		peak.Store(0)
		begin, at = cpu(), time.Now()
		batch(phase, limit, func(i int) error {
			// Queue before dispatch, inside the per-request latency measurement.
			if gate != nil {
				gate <- struct{}{}
				defer func() { <-gate }()
			}
			if err := procs[i].Prompt(fmt.Sprintf("%05d", i) + strings.Repeat("x", 1019)); err != nil {
				return err
			}
			timeout := time.NewTimer(wait)
			defer timeout.Stop()
			ok := false
			for {
				select {
				case e := <-events[i]:
					if e.Type == "assistant.message" {
						ok = e.Text == answer
						continue
					}
					if e.Type == "run.completed" && ok {
						return nil
					}
					return fmt.Errorf("terminal %s correct=%v", e.Type, ok)
				case <-procs[i].(*remote).done:
					return fmt.Errorf("agent exited: %v", procs[i].Wait())
				case <-timeout.C:
					return fmt.Errorf("timeout")
				}
			}
		})
		t.Logf("%s avg %.3f cores", phase, (cpu()-begin)/time.Since(at).Seconds())
		if calls.Load() != int64((round+1)*n) || peak.Load() > int64(maxRuns) {
			t.Fatalf("%s: unexpected request count or concurrency", phase)
		}
	}
	batch("stop", min(n, 32*count), func(i int) error {
		if err := procs[i].Stop(); err != nil {
			return err
		}
		return procs[i].Wait()
	})
}

func loadSize(t *testing.T, key string, fallback, limit int) int {
	t.Helper()
	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 1 || v > limit {
		t.Fatalf("%s must be in [1,%d]", key, limit)
	}
	return v
}

func loadMemory(t *testing.T, pid int, file, key string) int {
	t.Helper()
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/%s", pid, file))
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		if strings.HasPrefix(line, key) {
			value, err := strconv.Atoi(strings.Fields(line)[1])
			if err != nil {
				t.Fatal(err)
			}
			return value
		}
	}
	t.Fatalf("missing %s for PID %d", key, pid)
	return 0
}
