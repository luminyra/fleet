// Package cluster dispatches one non-replayable Crew job per remote process.
// Crew owns delivery, fencing and interruption. During the job, a worker polls
// exchange for interactive input, so prompts never enter the command store.
package cluster

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/codec/json"
	"github.com/luminyra/crew"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/tide"
)

const kind = "fleet.agent"
const timeout = 10 * time.Second

// ErrUnavailable indicates that the requested placement cannot currently be satisfied.
var ErrUnavailable = errors.New("no online worker with matching model, template and capacity")

var validID = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
var errLost = errors.New("remote process unavailable")

type Hub struct {
	http.Handler
	crew      *crew.Hub
	history   history
	storage   *postgres
	mu        sync.Mutex
	active    map[string]*remote
	admission map[string]*agent.Admission
	policies  PolicyStore
	counts    map[string]int // active processes by node, guarded by mu
	watchers  sync.Map       // command ID -> chan struct{}, independent of mu during commits
	ids       []string
	closed    atomic.Bool
	stateMu   sync.RWMutex
	control   agent.ControlPlane
	cancel    context.CancelFunc
	wg        sync.WaitGroup
}

func New(tokens map[string]string) (*Hub, error) {
	return newHub(context.Background(), tokens, nil)
}

func newHub(startup context.Context, tokens map[string]string, storage *postgres) (*Hub, error) {
	h := &Hub{active: make(map[string]*remote), counts: make(map[string]int), storage: storage,
		control: agent.ControlPlane{Mode: "leader", Ready: true, Epoch: 1, Since: time.Now().UTC()}}
	identify, err := workerAuth(tokens)
	if err != nil {
		return nil, err
	}
	h.admission = make(map[string]*agent.Admission, len(tokens))
	for id := range tokens {
		h.admission[id] = &agent.Admission{}
		if !validID.MatchString(id) || id == "local" || id == "auto" {
			return nil, errors.New("invalid worker ID or missing, short or duplicated worker token")
		}
		h.ids = append(h.ids, id)
	}
	slices.Sort(h.ids)
	var processes tide.Store
	var executors crew.Store
	if storage == nil {
		processes, executors = tide.NewMemoryStore(), crew.NewMemoryStore()
	} else {
		processes, executors = storage.processes, storage.executors
	}
	engine, err := tide.New(processes, tide.Config{Observe: h.observe})
	if err != nil {
		return nil, err
	}
	h.crew, err = crew.New(crew.Config{
		Engine: engine, Store: executors,
		Kinds:       []crew.Kind{{Name: kind, Expiry: timeout}},
		MaxPollWait: 2 * time.Second, HeartbeatTimeout: 8 * time.Second,
		LeaseTTL: leaseTTL, AckTimeout: 4 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	if storage != nil {
		if err := storage.recover(startup, h.crew); err != nil || !h.Healthy(startup) {
			return nil, errors.New("cannot initialize or reconcile the Fleet PostgreSQL tables")
		}
	}
	mux := http.NewServeMux()
	mux.Handle("/", h.crew.Handler(crew.HandlerConfig{Identify: identify, NoWebSocket: true, MaxBodyBytes: 128 << 10}))
	mux.HandleFunc("POST /v1/exchange", func(w http.ResponseWriter, r *http.Request) {
		id, err := identify(r)
		if err != nil {
			w.WriteHeader(401)
			return
		}
		h.exchange(w, r, id)
	})
	// Keep the HTTP process reachable after a fencing failure, but stop Crew
	// transport traffic immediately. This prevents an old coordinator from
	// receiving or acknowledging work after another instance takes ownership.
	h.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !h.WriteAvailable() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		mux.ServeHTTP(w, r)
	})
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	h.wg.Go(func() {
		ticker := time.NewTicker(sweepInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if storage != nil && ctx.Err() == nil && !storage.pingOwner(ctx) {
					if ctx.Err() != nil {
						return
					}
					h.stateMu.Lock()
					h.control.Mode = "unavailable"
					h.control.Ready = false
					h.control.Reason = "lost coordinator lock"
					h.stateMu.Unlock()
					h.closed.Store(true)
					slog.Error("Fleet lost the PostgreSQL ownership lock; restart the control plane")
					_ = storage.pool.Close()
					return
				}
				sweep, stop := context.WithTimeout(ctx, 4*time.Second)
				_, err := engine.Sweep(sweep)
				stop()
				if err != nil && ctx.Err() == nil {
					slog.Error("Crew lease sweep failed")
				}
			}
		}
	})
	return h, nil
}

// Close follows manager shutdown, while the HTTP endpoint is still reachable.
func (h *Hub) Close() error {
	h.mu.Lock()
	h.closed.Store(true)
	for _, p := range h.active {
		p.cancel()
	}
	h.mu.Unlock()
	h.cancel()
	h.wg.Wait()
	if h.storage != nil {
		return h.storage.close()
	}
	return nil
}

// ControlPlane returns a copy of the coordinator state for read-only APIs.
func (h *Hub) ControlPlane() agent.ControlPlane {
	h.stateMu.RLock()
	defer h.stateMu.RUnlock()
	return h.control
}

// WriteAvailable reports whether this process currently owns the coordinator
// fence and is allowed to mutate Fleet state.
func (h *Hub) WriteAvailable() bool {
	state := h.ControlPlane()
	return state.Mode == "leader" && state.Ready && !h.closed.Load()
}

func (h *Hub) Nodes() []core.Node {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.nodes(h.ids)
}

func (h *Hub) nodes(ids []string) []core.Node {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	nodes := make([]core.Node, 0, len(ids))
	for _, id := range ids {
		n := core.Node{ID: id}
		ex, err := h.crew.Executor(ctx, id)
		if err == nil && json.Unmarshal(ex.Info, &n) == nil {
			n.Online = ex.Online && !ex.Draining && validCapacity(n)
			n.LastSeen = ex.Seen
		} else {
			n = core.Node{}
		}
		n.ID = id
		n.Active = h.counts[id]
		if !n.Shared || n.MaxRuns < 1 || n.MaxRuns > 256 {
			n.MaxRuns = 0
		}
		state := *h.admission[id]
		n.Admission = &state
		nodes = append(nodes, n)
	}
	return nodes
}

type PolicyStore interface {
	LoadPolicies(context.Context) (map[string]agent.Admission, error)
	SavePolicy(context.Context, string, agent.Admission) error
}

// BindPolicies restores only configured nodes, before accepting reservations.
func (h *Hub) BindPolicies(ctx context.Context, store PolicyStore) error {
	states, err := store.LoadPolicies(ctx)
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for id, state := range h.admission {
		state.Paused, state.Limit, state.Persistent = states[id].Paused, states[id].Limit, true
	}
	h.policies = store
	return nil
}

// SetAdmission serializes operator changes with both automatic and pinned
// reservations. It never revokes running or already reserved slots.
func (h *Hub) SetAdmission(id, action string, limit int) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	current := h.admission[id]
	if current == nil {
		return agent.ValidationError{Msg: "unknown node"}
	}
	state := *current
	switch action {
	case "pause":
		state.Paused = true
	case "resume":
		state.Paused = false
	case "reset":
		state.Limit = 0
	case "limit":
		n := h.nodes([]string{id})[0]
		if !n.Online || limit < 1 || limit > n.Capacity {
			return agent.ValidationError{Msg: "invalid worker capacity limit"}
		}
		state.Limit = limit
	default:
		return agent.ErrUnknownAction
	}
	if h.policies != nil {
		if err := h.policies.SavePolicy(context.Background(), id, state); err != nil {
			return err
		}
	}
	*current = state
	return nil
}

// Only dedicated shared workers may exceed the subprocess ceiling.
func validCapacity(n core.Node) bool {
	return n.Capacity > 0 && (n.Capacity <= 256 ||
		n.Shared && len(n.Templates) == 0 && len(n.BerthBindings) == 0 && n.Capacity <= 1024)
}

func supports(n core.Node, id string, c core.Config) bool {
	if c.BerthMachineID != "" && n.BerthBindings[id] != c.BerthMachineID {
		return false
	}
	return slices.Contains(n.Models, c.Model) && (c.Template == "" || slices.Contains(n.Templates, c.Template))
}

type launch struct {
	ID     string
	Config core.Config
}

func (h *Hub) reserve(id string, c core.Config, emit func(core.Event)) (*remote, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.Healthy(context.Background()) {
		return nil, ErrUnavailable
	}
	var chosen core.Node
	ids := h.ids
	if c.Node != "auto" {
		if _, ok := slices.BinarySearch(ids, c.Node); !ok {
			return nil, ErrUnavailable
		}
		ids = []string{c.Node}
	}
	for _, n := range h.nodes(ids) {
		n.Capacity = n.Admission.EffectiveCapacity(n.Capacity)
		if !n.Online || n.Active >= n.Capacity || !supports(n, id, c) {
			continue
		}
		if chosen.ID == "" || n.Active*chosen.Capacity < chosen.Active*n.Capacity {
			chosen = n
		}
	}
	if chosen.ID == "" {
		return nil, ErrUnavailable
	}
	c.Node = chosen.ID
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd, err := h.crew.Enqueue(ctx, crew.Enqueue{Kind: kind, Executor: chosen.ID, Payload: launch{id, c}})
	if err != nil {
		return nil, errors.New("Crew could not enqueue the agent")
	}
	p := &remote{hub: h, id: cmd.ID, node: chosen.ID, emit: emit, ready: make(chan struct{}), done: make(chan struct{}), input: make(chan instruction), seen: time.Now()}
	h.active[p.id] = p
	h.counts[p.node]++
	h.admission[p.node].Starting++
	h.wg.Go(p.watch)
	return p, nil
}

func (h *Hub) Start(id string, c core.Config, emit func(core.Event)) (core.Process, error) {
	p, err := h.reserve(id, c, emit)
	if err != nil {
		return nil, err
	}
	var failed, timedOut bool
	defer func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		state := h.admission[p.node]
		state.Starting--
		if failed {
			state.Failures++
		}
		if timedOut {
			state.Timeouts++
		}
	}()
	emit(core.Event{Type: "node.assigned", AssignedNode: p.node})
	select {
	case <-p.ready:
		return p, nil
	case <-p.done:
		failed = true
		return nil, errLost
	case <-time.After(timeout):
		failed, timedOut = true, true
		p.cancel()
		return nil, errors.New("worker startup timed out")
	}
}
