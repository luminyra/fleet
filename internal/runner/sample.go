package runner

import (
	"context"
	"errors"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	atoll "github.com/luminyra/atoll/sdk/go"
	"github.com/luminyra/fleet/internal/core"
)

type snapshot struct {
	mu   sync.Mutex
	at   time.Time
	rows map[int]core.Sample
	err  error
}

func (p *process) Sample() (core.Sample, error) {
	select {
	case <-p.exited:
		return core.Sample{}, errors.New("keel exited")
	default:
	}
	s := p.stats
	s.mu.Lock()
	defer s.mu.Unlock()
	pid := p.PID()
	if time.Since(s.at) >= time.Second || s.rows[pid].Processes == 0 && s.err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "/bin/ps", "-A", "-o", "pid=,ppid=,%cpu=,rss=")
		cmd.Env = []string{"LC_ALL=C"}
		data, err := cmd.Output()
		s.at, s.err = time.Now(), err
		s.rows = aggregate(string(data), s.at)
	}
	if s.err != nil {
		return core.Sample{}, s.err
	}
	row, ok := s.rows[pid]
	if !ok {
		return core.Sample{}, errors.New("keel not in process snapshot")
	}
	row.Container = p.container.Load()
	return row, nil
}

// ps reports RSS in KiB and CPU as a percentage of one core. Walk the
// parent links so children that start their own process groups count too.
func aggregate(data string, at time.Time) map[int]core.Sample {
	type row struct {
		parent int
		cpu    float64
		rss    int64
	}
	rows := map[int]row{}
	for line := range strings.Lines(data) {
		f := strings.Fields(line)
		if len(f) != 4 {
			continue
		}
		id, e1 := strconv.Atoi(f[0])
		parent, e2 := strconv.Atoi(f[1])
		cpu, e3 := strconv.ParseFloat(f[2], 64)
		rss, e4 := strconv.ParseInt(f[3], 10, 64)
		if e1 == nil && e2 == nil && e3 == nil && e4 == nil {
			rows[id] = row{parent, cpu, rss * 1024}
		}
	}
	totals := make(map[int]core.Sample, len(rows))
	for id, r := range rows {
		for depth := 0; id > 0 && depth < len(rows); depth++ {
			ancestor, ok := rows[id]
			if !ok {
				break
			}
			total := totals[id]
			total.At = at
			total.RSS += r.rss
			total.CPU += r.cpu
			total.Processes++
			totals[id] = total
			id = ancestor.parent
		}
	}
	return totals
}

// Poll independently from ps and Crew. Docker may wait for two CPU samples;
// neither process shutdown nor interactive commands should wait for a poll.
func (p *process) sampleContainer(ctx context.Context, box *atoll.Sandbox) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		poll, done := context.WithTimeout(ctx, 5*time.Second)
		stats, err := box.Stats(poll)
		done()
		if err == nil && !stats.At.IsZero() {
			p.container.Store(&stats)
		} else {
			p.container.Store(nil)
			if errors.Is(err, atoll.ErrNotFound) || errors.Is(err, atoll.ErrInvalid) || errors.Is(err, atoll.ErrDenied) || errors.Is(err, atoll.ErrUnauthenticated) {
				return
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
