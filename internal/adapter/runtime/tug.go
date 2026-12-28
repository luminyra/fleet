package runtime

import (
	"io"
	"os"

	"github.com/luminyra/codec/json"
	"github.com/luminyra/fleet/internal/application/agents"
	"github.com/luminyra/fleet/internal/domain/agent"
)

var _ agents.TugReader = (*TugReader)(nil)

type tugError struct {
	msg string
}

func (e tugError) Error() string { return e.msg }
func (e tugError) Unwrap() error { return agent.ErrTugUnavailable }

// TugReader reads and strictly validates the local `tug ps -json` file.
// Never run a command or take a path from an HTTP request.
type TugReader struct {
	Path func() string
}

func (r TugReader) path() string {
	if r.Path == nil {
		return ""
	}
	return r.Path()
}

func (r TugReader) Enabled() bool {
	return r.path() != ""
}

func (r TugReader) Snapshot() (agent.TugSnapshot, error) {
	const limit = 1 << 20
	f, err := os.Open(r.path())
	if err != nil {
		return agent.TugSnapshot{}, tugError{msg: "tug snapshot unavailable"}
	}
	defer f.Close()
	var snapshot agent.TugSnapshot
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || len(b) > limit {
		return agent.TugSnapshot{}, tugError{msg: "tug snapshot unreadable"}
	}
	if json.Unmarshal(b, &snapshot) != nil || !snapshot.Valid() {
		return agent.TugSnapshot{}, tugError{msg: "invalid tug snapshot"}
	}
	return snapshot, nil
}
