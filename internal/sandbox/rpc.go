package sandbox

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"sync"

	"github.com/luminyra/keel"
)

type frame map[string]any
type command struct{ ID, Type, Text string }

func readCommands(ctx context.Context, in io.Reader, cmds chan<- command, cancel context.CancelFunc) {
	defer cancel()
	sc := bufio.NewScanner(in)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		var c command
		if json.Unmarshal(sc.Bytes(), &c) != nil {
			return
		}
		select {
		case cmds <- c:
		case <-ctx.Done():
			return
		}
	}
}

type stream struct {
	mu     sync.Mutex
	enc    *json.Encoder
	cancel context.CancelFunc
}

func newStream(out io.Writer, cancel context.CancelFunc) *stream {
	return &stream{enc: json.NewEncoder(out), cancel: cancel}
}
func (s *stream) write(v frame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.enc.Encode(v); err != nil {
		s.cancel()
	}
}
func (s *stream) notice(kind, id, text string) {
	s.write(frame{"type": "event", "event": frame{"type": kind, "sandboxId": id, "text": text}})
}

// The child never forwards reasoning, tool arguments, file contents or
// upstream error bodies on the event channel.
func (s *stream) forward(e keel.Event) {
	if event := VisibleEvent(e); event != nil {
		s.write(event)
	}
}

// VisibleEvent limits both SDK paths to the same public RPC fields.
func VisibleEvent(e keel.Event) map[string]any {
	event := frame{"type": e.Type, "session": e.Session}
	switch e.Type {
	case keel.EventRunStarted, keel.EventError:
	case keel.EventUserMessage, keel.EventMessage:
		event["message"] = frame{"parts": []frame{{"type": "text", "text": e.Message.Text()}}}
	case keel.EventToolStarted:
		event["call"] = frame{"name": e.Call.Name}
	case keel.EventToolCompleted:
		event["result"] = frame{"name": e.Result.Name, "is_error": e.Result.IsError}
	case keel.EventRunCompleted:
		event["usage"] = e.Usage
		event["outcome"] = frame{"status": e.Outcome.Status}
	default:
		return nil
	}
	return frame{"type": "event", "event": event}
}
