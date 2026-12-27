package runner

import (
	"encoding/json"
	"strings"

	"github.com/luminyra/fleet/internal/core"
)

// Only expose final visible text and usage. Tool arguments, results, internal
// reasoning, stderr and upstream errors may contain sensitive information.
func decode(line []byte) (core.Event, error) {
	var frame struct {
		Type, ID string
		OK       bool
		Data     struct{ Session string }
		Event    struct {
			Type, Session, Text, SandboxID string
			Message                        struct{ Parts []struct{ Type, Text string } }
			Call, Result                   struct {
				Name    string
				IsError bool `json:"is_error"`
			}
			Usage   struct{ Input, Output, CacheRead, CacheWrite5m, CacheWrite1h int64 }
			Outcome struct{ Status string }
		}
	}
	var out core.Event
	if err := json.Unmarshal(line, &frame); err != nil {
		return out, err
	}
	switch frame.Type {
	case "ready":
		if frame.OK && frame.Data.Session != "" {
			out.Type = "ready"
			out.Session = frame.Data.Session
		}
	case "response":
		if !frame.OK {
			out.Type = "error"
			if frame.ID == "prompt" {
				out.Type = "run.failed"
			}
			out.Text = "keel rejected the request"
		}
	case "event":
		e := frame.Event
		out.Type = e.Type
		out.Session = e.Session
		switch e.Type {
		case "sandbox.creating", "sandbox.created", "sandbox.released", "sandbox.failed":
			out.Text, out.SandboxID = e.Text, e.SandboxID
		case "user.message", "message.completed":
			if e.Type == "message.completed" {
				out.Type = "assistant.message"
			}
			var text strings.Builder
			for _, part := range e.Message.Parts {
				if part.Type == "text" {
					text.WriteString(part.Text)
				}
			}
			out.Text = text.String()
			if out.Text == "" {
				out.Type = ""
			}
		case "berth.connected", "berth.failed":
			out.Text = e.Text
		case "approval.pending", "approval.done", "approval.denied", "approval.expired", "approval.failed",
			"approval.cancelled", "approval.cancel_failed", "approval.cancel_conflict", "approval.timeout":
			out.Text = e.Text
		case "tool.started":
			out.Text = e.Call.Name
		case "tool.completed":
			out.Text = e.Result.Name
			if e.Result.IsError {
				out.Text += " (failed)"
			}
		case "run.completed":
			// loom.Usage splits cached input from uncached tokens.
			u := e.Usage
			out.Input = u.Input + u.CacheRead + u.CacheWrite5m + u.CacheWrite1h
			out.Output = u.Output
			switch e.Outcome.Status {
			case "aborted":
				out.Type = "run.aborted"
			case "done":
			case "limit":
				out.Type = "run.failed"
				out.Text = "Run limit reached"
			default:
				out.Type = "run.failed"
				out.Text = "keel could not complete the run"
			}
		case "run.started":
		case "error":
			out.Text = "keel reported a runtime error"
		default:
			out.Type = ""
		}
	}
	return out, nil
}
