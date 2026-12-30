package fleet

import "time"

// Config is the persisted agent definition.
type Config struct {
	BerthMachineID string `json:"berthMachineId,omitempty"`
	Node           string `json:"node,omitempty"`
	Template       string `json:"template,omitempty"`
	Name           string `json:"name"`
	Model          string `json:"model"`
	Workspace      string `json:"workspace"`
}

// ContainerStats captures a point-in-time container resource reading.
type ContainerStats struct {
	At          time.Time `json:"at"`
	CPU         *float64  `json:"cpu"`
	CPULimit    float64   `json:"cpuLimit"`
	Memory      int64     `json:"memory"`
	MemoryLimit int64     `json:"memoryLimit"`
	PIDs        int64     `json:"pids"`
	ReadBytes   int64     `json:"readBytes"`
	WriteBytes  int64     `json:"writeBytes"`
}

// Sample is a process (and optional container) resource observation.
type Sample struct {
	Container *ContainerStats `json:"container,omitempty"`
	At        time.Time       `json:"at"`
	CPU       float64         `json:"cpu"`
	RSS       int64           `json:"rss"`
	Processes int             `json:"processes"`
}

// Event is a lifecycle or conversation event emitted by an agent runtime.
type Event struct {
	AssignedNode string    `json:"assignedNode,omitempty"`
	SandboxID    string    `json:"sandboxId,omitempty"`
	At           time.Time `json:"at"`
	Type         string    `json:"type"`
	Text         string    `json:"text"`
	Session      string    `json:"session,omitempty"`
	Input        int64     `json:"input,omitempty"`
	Output       int64     `json:"output,omitempty"`
}

// Agent is the operator-facing view of a configured and supervised agent.
type Agent struct {
	AssignedNode string `json:"assignedNode,omitempty"`
	SandboxID    string `json:"sandboxId,omitempty"`
	Config
	ID        string     `json:"id"`
	Status    string     `json:"status"`
	PID       int        `json:"pid"`
	Session   string     `json:"session"`
	StartedAt *time.Time `json:"startedAt,omitempty"`
	Events    []Event    `json:"events,omitempty"`
	Samples   []Sample   `json:"samples,omitempty"`
	// Desired is the state that operators last asked for: "running" or
	// "stopped". Fleet restarts an agent that should run but does not.
	Desired string `json:"desired,omitempty"`
	// Recovery is set while an agent that should run does not.
	Recovery *Recovery `json:"recovery,omitempty"`
}

// Recovery describes the next automatic start of an agent.
type Recovery struct {
	// State is "waiting", or "suspended" once the agent has failed too
	// often and only an operator can start it.
	State string `json:"state"`
	// Reason is a stable code, such as "no_worker" or "exited".
	Reason string `json:"reason"`
	// Attempts counts the starts that failed or did not last, in a row.
	Attempts int        `json:"attempts"`
	NextAt   *time.Time `json:"nextAt,omitempty"`
}

// Node advertises a remote worker's allowed models and sandbox templates.
type Node struct {
	Shared        bool              `json:"shared"`
	MaxRuns       int               `json:"maxRuns,omitempty"`
	Admission     *Admission        `json:"admission,omitempty"`
	BerthBindings map[string]string `json:"berthBindings,omitempty"`
	ID            string            `json:"id"`
	Online        bool              `json:"online"`
	Active        int               `json:"active"`
	Capacity      int               `json:"capacity"`
	Models        []string          `json:"models"`
	Templates     []string          `json:"templates"`
	LastSeen      time.Time         `json:"lastSeen"`
}

// Admission reports coordinator-local placement controls and startup counters.
// Limit zero follows the registered capacity. Starting is included in Active.
type Admission struct {
	Persistent bool   `json:"persistent,omitempty"`
	Paused     bool   `json:"paused"`
	Limit      int    `json:"limit"`
	Starting   int    `json:"starting"`
	Failures   uint64 `json:"failures"`
	Timeouts   uint64 `json:"timeouts"`
}

// ControlPlane describes the coordinator's leadership and write availability.
// Epoch grows each time a coordinator takes ownership of the store.
// Values are deliberately coarse so the response never exposes database or
// credential details when a coordinator loses its fence.
type ControlPlane struct {
	Mode   string    `json:"mode"`
	Ready  bool      `json:"ready"`
	Epoch  uint64    `json:"epoch"`
	Since  time.Time `json:"since"`
	Reason string    `json:"reason,omitempty"`
}

// Info describes the coordinator's static and dynamic placement capabilities.
type Info struct {
	Batches      bool          `json:"batches,omitempty"`
	Storage      string        `json:"storage"`
	Root         string        `json:"root"`
	Models       []string      `json:"models"`
	Nodes        []Node        `json:"nodes"`
	Templates    []string      `json:"templates"`
	ControlPlane *ControlPlane `json:"controlPlane,omitempty"`
}

// AgentPage is a filtered, sorted slice of agents with catalog-wide summary counts.
type AgentPage struct {
	AssignedNode string  `json:"assignedNode,omitempty"`
	Status       string  `json:"status,omitempty"`
	Items        []Agent `json:"items"`
	Total        int     `json:"total"`
	Summary      Summary `json:"summary"`
}

// Summary aggregates liveness and resource metrics across the entire catalog.
type Summary struct {
	Total               int      `json:"total"`
	Online              int      `json:"online"`
	Busy                int      `json:"busy"`
	Failed              int      `json:"failed"`
	FailedNames         []string `json:"failedNames"`
	ProcessSamples      int      `json:"processSamples"`
	ProcessCPU          float64  `json:"processCpu"`
	ProcessRSS          int64    `json:"processRss"`
	Containers          int      `json:"containers"`
	ContainerSamples    int      `json:"containerSamples"`
	ContainerCPUPending bool     `json:"containerCpuPending"`
	ContainerCPU        float64  `json:"containerCpu"`
	ContainerMemory     int64    `json:"containerMemory"`
}

// AgentQuery specifies filter and pagination parameters for catalog listing.
type AgentQuery struct {
	AssignedNode string
	Query        string
	Status       string
	Offset       int
	Limit        int
}

// CrewSnapshot is the read-only metadata view of Crew executors and commands.
type CrewSnapshot struct {
	Enabled   bool          `json:"enabled"`
	Executors []Executor    `json:"executors"`
	Commands  []CrewCommand `json:"commands"`
	More      bool          `json:"more"`
}

// Executor describes a single connected Crew worker executor.
type Executor struct {
	ID         string    `json:"id"`
	Generation int64     `json:"generation"`
	Online     bool      `json:"online"`
	Draining   bool      `json:"draining"`
	Seen       time.Time `json:"seen,omitzero"`
}

// CrewCommand describes an in-flight or recent Crew command metadata record.
type CrewCommand struct {
	ID       string    `json:"id"`
	Executor string    `json:"executor"`
	State    string    `json:"state"`
	Delivery int64     `json:"delivery"`
	Attempts int       `json:"attempts"`
	Updated  time.Time `json:"updated"`
}

// TideSnapshot is the read-only metadata view of Tide lease transitions.
type TideSnapshot struct {
	Enabled      bool         `json:"enabled"`
	LeaseSeconds int          `json:"leaseSeconds"`
	SweepSeconds int          `json:"sweepSeconds"`
	Transitions  []Transition `json:"transitions"`
}

// Transition describes a single Tide state machine transition.
type Transition struct {
	ID      string    `json:"id"`
	Kind    string    `json:"kind"`
	Event   string    `json:"event"`
	From    string    `json:"from"`
	To      string    `json:"to"`
	Trigger string    `json:"trigger"`
	Version int64     `json:"version"`
	Time    time.Time `json:"time"`
}

// TugSnapshot is the strictly validated metadata emitted by `tug ps -json`.
type TugSnapshot struct {
	ObservedAt time.Time    `json:"observedAt"`
	Services   []TugService `json:"services"`
}

// TugService describes one local service entry in a TugSnapshot.
type TugService struct {
	Name    string   `json:"name"`
	PID     int      `json:"pid"`
	Address string   `json:"address,omitempty"`
	After   []string `json:"after,omitempty"`
}

// AuditQuery lists Fleet operations on agents, newest first. Each nonempty
// filter must match; cursors are only valid with the filters that issued them.
type AuditQuery struct {
	AgentID, ActorID, Action, Outcome, Cursor string
	Limit                                     int
}

// AuditEntry exposes only operation metadata, independent of any optional
// details or client information attached to the underlying Wake event.
type AuditEntry struct {
	BatchID   string    `json:"batchId,omitempty"`
	NodeID    string    `json:"nodeId,omitempty"`
	ID        string    `json:"id"`
	At        time.Time `json:"at"`
	ActorID   string    `json:"actorId"`
	ActorKind string    `json:"actorKind"`
	Action    string    `json:"action"`
	AgentID   string    `json:"agentId"`
	Outcome   string    `json:"outcome"`
}

// AuditPage describes records available from the current Fleet storage mode.
type AuditPage struct {
	Storage    string       `json:"storage"`
	Items      []AuditEntry `json:"items"`
	NextCursor string       `json:"nextCursor,omitempty"`
}

// Task contains allowlisted metadata only. All recorded times are UTC RFC3339.
// The actual end time is unknown when Fleet recovers an unfinished task.
type Task struct {
	ID         string `json:"id"`
	AgentID    string `json:"agentId"`
	AgentName  string `json:"agentName"`
	Model      string `json:"model"`
	Status     string `json:"status"`
	StartedAt  string `json:"startedAt"`
	FinishedAt string `json:"finishedAt,omitempty"`
}

// TaskQuery filters prompt history, using the cursor from the previous page.
type TaskQuery struct {
	Agent, Status, Cursor string
	Limit                 int
}

// TaskPage contains prompt metadata in reverse chronological order.
type TaskPage struct {
	Items      []Task `json:"items"`
	NextCursor string `json:"nextCursor,omitempty"`
}

// BatchSelection selects agents by explicit IDs, all matches or a previous batch.
type BatchSelection struct {
	Action       string   `json:"action"`
	All          bool     `json:"all,omitempty"`
	IDs          []string `json:"ids,omitempty"`
	Query        string   `json:"q,omitempty"`
	Status       string   `json:"status,omitempty"`
	AssignedNode string   `json:"assignedNode,omitempty"`
	RetryOf      string   `json:"retryOf,omitempty"`
}

// BatchPreview identifies the proposed operation until its confirmation token expires.
type BatchPreview struct {
	Token     string    `json:"token"`
	Total     int       `json:"total"`
	Action    string    `json:"action"`
	ExpiresAt time.Time `json:"expiresAt"`
}

// Batch summarizes one bulk start or stop operation.
type Batch struct {
	ID           string    `json:"id"`
	Action       string    `json:"action"`
	AssignedNode string    `json:"assignedNode,omitempty"`
	RetryOf      string    `json:"retryOf,omitempty"`
	CreatedAt    time.Time `json:"createdAt"`
	Status       string    `json:"status"`
	Total        int       `json:"total"`
	Running      int       `json:"running"`
	Succeeded    int       `json:"succeeded"`
	Failed       int       `json:"failed"`
}

// BatchFailure describes one failed operation without agent output.
type BatchFailure struct {
	AgentID string `json:"agentId"`
	Code    string `json:"code"`
}

// BatchRecord combines batch progress and one page of failures.
type BatchRecord struct {
	Batch    Batch          `json:"batch"`
	Failures []BatchFailure `json:"failures"`
	// Skipped is a page of the agents that a canceled or interrupted batch
	// never reached.
	Skipped []string `json:"skipped,omitempty"`
}

// Job is the public representation of a one-shot job.
type Job struct {
	ID      string `json:"id"`
	Status  string `json:"status"`
	Version int    `json:"version"`
	Result  string `json:"result,omitempty"`
	Input   int64  `json:"input,omitempty"`
	Output  int64  `json:"output,omitempty"`
}

// JobEvent records a single public status transition in a job's timeline.
type JobEvent struct {
	Seq    int       `json:"seq"`
	Status string    `json:"status"`
	At     time.Time `json:"at"`
}
