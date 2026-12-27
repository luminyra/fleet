package api

import (
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"time"

	"github.com/luminyra/codec/json"
)

// Only the metadata emitted by tug ps -json can cross the admin endpoint.
// Never run a command or take a path from an HTTP request.
type tugSnapshot struct {
	ObservedAt time.Time `json:"observedAt"`
	Services   []struct {
		Name    string   `json:"name"`
		PID     int      `json:"pid"`
		Address string   `json:"address,omitempty"`
		After   []string `json:"after,omitempty"`
	} `json:"services"`
}

var tugName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,30}$`)

func (snapshot *tugSnapshot) valid() bool {
	if snapshot.ObservedAt.IsZero() || snapshot.Services == nil {
		return false
	}
	for _, service := range snapshot.Services {
		if !tugName.MatchString(service.Name) || service.PID < 0 {
			return false
		}
		for _, name := range service.After {
			if !tugName.MatchString(name) {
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

func (s *Server) tug(w http.ResponseWriter, _ *http.Request) {
	const limit = 1 << 20
	f, err := os.Open(s.TugSnapshot)
	if err != nil {
		fail(w, http.StatusServiceUnavailable, "tug snapshot unavailable")
		return
	}
	defer f.Close()
	var snapshot tugSnapshot
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || len(b) > limit {
		fail(w, http.StatusServiceUnavailable, "tug snapshot unreadable")
		return
	}
	if json.Unmarshal(b, &snapshot) != nil || !snapshot.valid() {
		fail(w, http.StatusServiceUnavailable, "invalid tug snapshot")
		return
	}
	reply(w, http.StatusOK, snapshot)
}
