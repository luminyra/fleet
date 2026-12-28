// Package task describes the operator-visible history of Fleet agent prompts.
package task

import (
	"errors"
	"regexp"
	"strings"
	"unicode"
)

const (
	Running     = "running"
	Completed   = "completed"
	Failed      = "failed"
	Aborted     = "aborted"
	Interrupted = "interrupted"
)

// Task contains allowlisted metadata only. All recorded times are UTC RFC3339.
// The actual end time is unknown when Fleet recovers an unfinished task.
type Task struct {
	ID         string `json:"id" db:"id"`
	AgentID    string `json:"agentId" db:"agent_id"`
	AgentName  string `json:"agentName" db:"agent_name"`
	Model      string `json:"model" db:"model"`
	Status     string `json:"status" db:"status"`
	StartedAt  string `json:"startedAt" db:"started_at"`
	FinishedAt string `json:"finishedAt,omitempty" db:"finished_at"`
}

type Query struct {
	Agent, Status, Cursor string
	Limit                 int
}

type Page struct {
	Items      []Task `json:"items"`
	NextCursor string `json:"nextCursor,omitempty"`
}

var ErrInvalidQuery = errors.New("invalid task history query")
var cursorPattern = regexp.MustCompile(`^[0-9a-f]{16}-[0-9a-f]{24}$`)

func (q Query) Validate() error {
	switch q.Status {
	case "", Running, Completed, Failed, Aborted, Interrupted:
	default:
		return ErrInvalidQuery
	}
	if q.Limit < 0 || q.Limit > 100 || len(q.Agent) > 128 || strings.IndexFunc(q.Agent, unicode.IsControl) >= 0 || (q.Cursor != "" && !cursorPattern.MatchString(q.Cursor)) {
		return ErrInvalidQuery
	}
	return nil
}
