package agent

import (
	"net/url"
	"regexp"
	"time"
)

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

var tugNamePattern = regexp.MustCompile(`^[a-z][a-z0-9-]{0,30}$`)

// Valid verifies that a tug snapshot contains only safe service metadata with
// no embedded credentials, paths, or query parameters.
func (snapshot TugSnapshot) Valid() bool {
	if snapshot.ObservedAt.IsZero() || snapshot.Services == nil {
		return false
	}
	for _, service := range snapshot.Services {
		if !tugNamePattern.MatchString(service.Name) || service.PID < 0 {
			return false
		}
		for _, name := range service.After {
			if !tugNamePattern.MatchString(name) {
				return false
			}
		}
		if service.Address == "" {
			continue
		}
		u, err := url.Parse(service.Address)
		if err != nil || u.Hostname() == "" {
			return false
		}
		switch u.Scheme {
		case "http", "https", "ws", "wss":
			if service.Address != u.Scheme+"://"+u.Host {
				return false
			}
		default:
			return false
		}
	}
	return true
}
