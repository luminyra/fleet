// Package core defines Fleet's control plane and runner boundary.
package core

import (
	"regexp"
	"time"

	atoll "github.com/luminyra/atoll/sdk/go"
	"github.com/luminyra/fleet/internal/domain/agent"
	ward "github.com/luminyra/ward/sdk/go"
)

// Node advertises a worker's allowed models and sandbox templates.
type Node struct {
	MaxRuns       int               `json:"maxRuns,omitempty"`
	Admission     *agent.Admission  `json:"-"`
	Shared        bool              `json:"shared,omitempty"`
	BerthBindings map[string]string `json:"berthBindings,omitempty"`
	ID            string            `json:"id"`
	Online        bool              `json:"online"`
	Active        int               `json:"active"`
	Capacity      int               `json:"capacity"`
	Models        []string          `json:"models"`
	Templates     []string          `json:"templates"`
	LastSeen      time.Time         `json:"lastSeen"`
}
type Config struct {
	// BerthMachineID is the public Ward principal used for plugin management.
	// It grants no runtime credentials.
	BerthMachineID string `json:"berthMachineId,omitempty"`
	Node           string `json:"node,omitempty"`
	Template       string `json:"template,omitempty"`
	Name           string `json:"name"`
	Model          string `json:"model"`
	Workspace      string `json:"workspace"`
	// User is the end user a one-shot job is for, named to the model gateway.
	// Only a job sets it. It is never read from or written to JSON.
	User string `json:"-"`
}
type Sample struct {
	Container *atoll.Stats `json:"container,omitempty"`
	At        time.Time    `json:"at"`
	CPU       float64      `json:"cpu"`
	RSS       int64        `json:"rss"`
	Processes int          `json:"processes"`
}
type Event struct {
	AssignedNode string `json:"assignedNode,omitempty"`
	SandboxID    string `json:"sandboxId,omitempty"`

	At      time.Time `json:"at"`
	Type    string    `json:"type"`
	Text    string    `json:"text"`
	Session string    `json:"session,omitempty"`
	Input   int64     `json:"input,omitempty"`
	Output  int64     `json:"output,omitempty"`
}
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

	Desired  string          `json:"desired,omitempty"`
	Recovery *agent.Recovery `json:"recovery,omitempty"`
}
type Process interface {
	PID() int
	Prompt(string) error
	Abort() error
	Stop() error
	Wait() error
	Sample() (Sample, error)
}
type Start func(id string, cfg Config, emit func(Event)) (Process, error)

var berthMachine = regexp.MustCompile("^" + ward.MachinePrefix + "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")

// ValidBerthMachine accepts an unbound agent or a canonical Ward machine ID.
func (c Config) ValidBerthMachine() bool {
	return c.BerthMachineID == "" || berthMachine.MatchString(c.BerthMachineID)
}
