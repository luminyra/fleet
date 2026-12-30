package agent

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
)

const (
	StatusStopped  = "stopped"
	StatusStarting = "starting"
	StatusRunning  = "running"
	StatusBusy     = "busy"
	StatusStopping = "stopping"
	StatusFailed   = "failed"

	ActionStart   = "start"
	ActionStop    = "stop"
	ActionRestart = "restart"
	ActionAbort   = "abort"
	ActionPrompt  = "prompt"

	wardMachinePrefix = "machine_"
)

// Config is the persisted agent definition.
type Config struct {
	BerthMachineID string `json:"berthMachineId,omitempty"`
	Node           string `json:"node,omitempty"`
	Template       string `json:"template,omitempty"`
	Name           string `json:"name"`
	Model          string `json:"model"`
	Workspace      string `json:"workspace"`
}

// Fingerprint identifies the definition, to detect a later edit.
func (c Config) Fingerprint() string {
	b, _ := json.Marshal(c) // strings only
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

// Definitions maps canonical agent IDs to persisted Configs.
type Definitions map[string]Config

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
	// Desired is the state that operators last asked for: running or stopped.
	Desired string `json:"desired,omitempty"`
	// Recovery is set while an agent that should run does not.
	Recovery *Recovery `json:"recovery,omitempty"`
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

// EffectiveCapacity applies operator controls without revoking existing slots.
func (a *Admission) EffectiveCapacity(capacity int) int {
	if a == nil {
		return capacity
	}
	if a.Paused {
		return 0
	}
	if a.Limit > 0 {
		return min(capacity, a.Limit)
	}
	return capacity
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

// MetricsSnapshot holds the read-only state needed to render Prometheus metrics.
type MetricsSnapshot struct {
	Nodes  []Node
	Agents []Agent
}

// Page is a filtered, sorted slice of agents with catalog-wide summary counts.
type Page struct {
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

// PageRequest specifies filter and pagination parameters for catalog listing.
type PageRequest struct {
	AssignedNode string
	Query        string
	Status       string
	Offset       int
	Limit        int
}

// Validate checks pagination bounds and status filter values.
func (r PageRequest) Validate() error {
	if r.Limit < 1 || r.Limit > 100 {
		return ValidationError{Msg: "limit must be between 1 and 100"}
	}
	if r.Offset < 0 {
		return ValidationError{Msg: "offset must be non-negative"}
	}
	if r.Status != "" && !ValidStatus(r.Status) {
		return ValidationError{Msg: "unknown agent status"}
	}
	return nil
}

// PlacementPolicy supplies the coordinator's allowlists for Config validation.
type PlacementPolicy struct {
	Models                 []string
	Templates              []string
	Nodes                  []Node
	HasRemoteNodes         bool
	ValidateLocalWorkspace func(workspace string) error
}

var (
	berthMachinePattern = regexp.MustCompile("^" + wardMachinePrefix + "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
	validIDPattern      = regexp.MustCompile("^[A-Z2-7]{26,}$")
)

// ValidID reports whether id is a canonical Base32 Fleet agent identifier.
func ValidID(id string) bool {
	return validIDPattern.MatchString(id)
}

// ValidBerthMachineID accepts an unbound agent or a canonical Ward machine ID.
func ValidBerthMachineID(id string) bool {
	return id == "" || berthMachinePattern.MatchString(id)
}

// ValidBerthMachine accepts an unbound agent or a canonical Ward machine ID.
func (c Config) ValidBerthMachine() bool {
	return ValidBerthMachineID(c.BerthMachineID)
}

// ValidateStructure checks pure value invariants that do not depend on dynamic
// coordinator allowlists or filesystem resolution.
func (c Config) ValidateStructure() error {
	if !c.ValidBerthMachine() {
		return ValidationError{Msg: "invalid Berth machine ID"}
	}
	if strings.TrimSpace(c.Name) == "" || len(c.Name) > 120 || strings.IndexFunc(c.Name, unicode.IsControl) >= 0 {
		return ValidationError{Msg: "invalid name"}
	}
	return nil
}

// ValidateConfig checks c against structure rules and the coordinator's
// model, node, template, and workspace placement policy.
func ValidateConfig(c Config, policy PlacementPolicy) error {
	if err := c.ValidateStructure(); err != nil {
		return err
	}
	if !slices.Contains(policy.Models, c.Model) {
		return ValidationError{Msg: "model not allowed"}
	}
	if c.Node != "" {
		if !policy.HasRemoteNodes {
			return ValidationError{Msg: "no remote workers configured"}
		}
		if c.Node != "auto" && !slices.ContainsFunc(policy.Nodes, func(n Node) bool { return n.ID == c.Node }) {
			return ValidationError{Msg: "unknown node"}
		}
	}
	if c.Template != "" {
		if c.Workspace != "/work" {
			return ValidationError{Msg: "sandbox workspace must be /work"}
		}
		if c.Node == "" && !slices.Contains(policy.Templates, c.Template) {
			return ValidationError{Msg: "template not allowed"}
		}
		if c.Node != "" && !slices.ContainsFunc(policy.Nodes, func(n Node) bool {
			return (c.Node == "auto" || c.Node == n.ID) && slices.Contains(n.Templates, c.Template)
		}) {
			return ValidationError{Msg: "template not available on worker"}
		}
		return nil
	}
	if c.Node != "" {
		if !filepath.IsLocal(c.Workspace) || strings.ContainsAny(c.Workspace, "\\\x00") || filepath.Clean(c.Workspace) != c.Workspace {
			return ValidationError{Msg: "invalid relative worker workspace"}
		}
		return nil
	}
	if policy.ValidateLocalWorkspace == nil {
		return ValidationError{Msg: "invalid workspace"}
	}
	if err := policy.ValidateLocalWorkspace(c.Workspace); err != nil {
		return ValidationError{Msg: "invalid workspace"}
	}
	return nil
}

// Validate checks catalog-wide invariants: non-nil map, canonical agent IDs,
// valid Berth machine IDs, and unique machine assignment.
func (configs Definitions) Validate() error {
	if configs == nil {
		return errors.New("invalid agent catalog")
	}
	machines := map[string]bool{}
	for id, c := range configs {
		if !c.ValidBerthMachine() {
			return ValidationError{Msg: "invalid Berth machine ID"}
		}
		if machine := c.BerthMachineID; machine != "" {
			if machines[machine] {
				return ErrMachineAssigned
			}
			machines[machine] = true
		}
		if !ValidID(id) {
			return errors.New("invalid agent id in catalog")
		}
	}
	return nil
}

// Within reports whether path is lexically contained within root.
func Within(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && filepath.IsLocal(rel)
}

// ValidStatus reports whether s is a recognized agent runtime status.
func ValidStatus(s string) bool {
	switch s {
	case StatusStopped, StatusStarting, StatusRunning, StatusBusy, StatusStopping, StatusFailed:
		return true
	default:
		return false
	}
}

// ValidAction reports whether action is a supported lifecycle action.
func ValidAction(action string) bool {
	switch action {
	case ActionStart, ActionStop, ActionRestart, ActionAbort, ActionPrompt:
		return true
	default:
		return false
	}
}

// ActionRequiresHealthyCatalog reports whether an action must be blocked when
// the backing PostgreSQL catalog is unhealthy. Stop and abort stay available
// during database outages.
func ActionRequiresHealthyCatalog(action string) bool {
	return action == ActionStart || action == ActionRestart || action == ActionPrompt
}

// ConfigResetsHistory reports whether changing from prev to next crosses a
// runtime boundary that must clear in-memory session history and samples.
func ConfigResetsHistory(prev, next Config) bool {
	return prev.Workspace != next.Workspace ||
		prev.Model != next.Model ||
		prev.Node != next.Node ||
		prev.Template != next.Template
}

// CanMutateConfig reports whether an agent's definition can be edited or
// deleted in its current runtime state.
func CanMutateConfig(closed, inCommand, hasProcess bool) bool {
	return !closed && !inCommand && !hasProcess
}

// CanPerformAction reports whether action is valid for the agent's current
// status and process presence.
func CanPerformAction(action, status string, hasProcess bool) bool {
	switch action {
	case ActionStart:
		return !hasProcess
	case ActionStop:
		return hasProcess
	case ActionRestart:
		return true
	case ActionPrompt:
		return status == StatusRunning && hasProcess
	case ActionAbort:
		return status == StatusBusy && hasProcess
	default:
		return false
	}
}
