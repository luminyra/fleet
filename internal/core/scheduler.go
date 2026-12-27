package core

import "time"

// Only metadata crosses the operator API. Command payloads, worker info,
// progress, error messages and results belong to the worker protocol.
type CrewSnapshot struct {
	Enabled   bool       `json:"enabled"`
	Executors []Executor `json:"executors"`
	Commands  []Command  `json:"commands"`
	More      bool       `json:"more"`
}

type Executor struct {
	ID         string    `json:"id"`
	Generation int64     `json:"generation"`
	Online     bool      `json:"online"`
	Draining   bool      `json:"draining"`
	Seen       time.Time `json:"seen,omitzero"`
}

type Command struct {
	ID       string    `json:"id"`
	Executor string    `json:"executor"`
	State    string    `json:"state"`
	Delivery int64     `json:"delivery"`
	Attempts int       `json:"attempts"`
	Updated  time.Time `json:"updated"`
}

type TideSnapshot struct {
	Enabled      bool         `json:"enabled"`
	LeaseSeconds int          `json:"leaseSeconds"`
	SweepSeconds int          `json:"sweepSeconds"`
	Transitions  []Transition `json:"transitions"`
}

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
