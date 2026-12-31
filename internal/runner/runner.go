// Package runner runs Keel agents in shared or isolated processes.
package runner

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	atoll "github.com/luminyra/atoll/sdk/go"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/hosted"
	"github.com/luminyra/fleet/internal/identity"
	"github.com/luminyra/fleet/internal/sandbox"
	"github.com/luminyra/seal"
	"github.com/luminyra/veil"
)

type process struct {
	cmd             *exec.Cmd
	in              *os.File
	writes          sync.Mutex
	exited, drained chan struct{}
	err             error // published by closing exited
	stats           *snapshot
	container       atomic.Pointer[atoll.Stats]
	atoll           *atoll.Client
	startup, grace  time.Duration
}

// New shares a process snapshot across all agents started by this factory.
func New(binary, dataDir string) core.Start {
	stats := new(snapshot)
	return func(id string, cfg core.Config, emit func(core.Event)) (core.Process, error) {
		if !filepath.IsLocal(id) || filepath.Base(id) != id || id == "." {
			return nil, errors.New("invalid agent ID")
		}
		home := filepath.Join(dataDir, id)
		if err := os.MkdirAll(home, 0700); err != nil {
			return nil, err
		}
		var source seal.TokenSource
		endpoint := os.Getenv("FLEET_BERTH_URL")
		if cfg.BerthMachineID != "" && endpoint == "" {
			emit(core.Event{Type: "berth.disabled"})
		}
		if cfg.BerthMachineID != "" && endpoint != "" {
			if !identity.Endpoint(endpoint) {
				return nil, errors.New("invalid Berth endpoint")
			}
			var err error
			source, err = identity.Berth(dataDir, id, cfg.BerthMachineID)
			if err != nil {
				return nil, err
			}
		}
		cmd, startup, grace, err := command(binary, home, id, cfg, source != nil)
		if err != nil {
			return nil, err
		}
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Env = []string{"HOME=" + home, "PATH=/usr/bin:/bin:/usr/sbin:/sbin:/opt/homebrew/bin:/usr/local/bin"}
		var secrets []string
		keys := providerEnv(cfg.Model)
		if cfg.Template != "" {
			keys = append(keys, identity.AtollEnv()...)
		}
		for _, k := range keys {
			if v := os.Getenv(k); v != "" {
				cmd.Env = append(cmd.Env, k+"="+v)
				secrets = append(secrets, v, "[redacted]")
			}
		}
		// Not an argument: every user of the host can read those.
		if cfg.Template != "" && cfg.User != "" {
			cmd.Env = append(cmd.Env, sandbox.UserEnv+"="+cfg.User)
		}
		var client *atoll.Client
		if cfg.Template != "" {
			source, err := identity.Atoll()
			if err != nil {
				return nil, err
			}
			client, err = atoll.New(atoll.Config{URL: os.Getenv("FLEET_ATOLL_URL"), Token: source.Token, Retry: -1})
			if err != nil {
				return nil, err
			}
		}
		r, w, err := os.Pipe()
		if err != nil {
			return nil, err
		}
		defer r.Close()
		cmd.Stdin = r
		// Own both pipes so Wait can reap the leader even if a descendant
		// inherits stdout. Drain the final frames separately before reporting exit.
		out, child, err := os.Pipe()
		if err != nil {
			w.Close()
			return nil, err
		}
		defer child.Close()
		cmd.Stdout = child
		stopBroker, err := attachBroker(cmd, source, endpoint)
		if err != nil {
			w.Close()
			out.Close()
			return nil, err
		}
		for _, f := range cmd.ExtraFiles {
			defer f.Close()
		}
		if err := cmd.Start(); err != nil {
			stopBroker()
			w.Close()
			out.Close()
			return nil, err
		}
		p := &process{cmd: cmd, atoll: client, in: w, exited: make(chan struct{}), drained: make(chan struct{}), stats: stats, startup: startup, grace: grace}
		go func() {
			p.err = cmd.Wait()
			stopBroker()
			// A detached descendant must not keep the drain goroutine alive.
			_ = out.SetReadDeadline(time.Now().Add(2 * time.Second))
			_ = p.killGroup()
			w.Close()
			close(p.exited)
		}()
		go p.read(out, strings.NewReplacer(secrets...), emit)
		return p, nil
	}
}

// Match keel's built-in model references without exposing other providers'
// credentials. Explicit provider/model references take precedence.
func providerEnv(model string) []string {
	provider, name := sandbox.Provider(model)
	if name == "" {
		return nil
	}
	var keys []string
	if provider.APIKeyEnv != "" {
		keys = append(keys, provider.APIKeyEnv)
	}
	if provider.BaseURLEnv != "" {
		keys = append(keys, provider.BaseURLEnv)
	}
	return keys
}

func (p *process) PID() int                 { return p.cmd.Process.Pid }
func (p *process) Wait() error              { <-p.exited; <-p.drained; return p.err }
func (p *process) Prompt(text string) error { return p.send("prompt", text) }
func (p *process) Abort() error             { return p.send("abort", "") }
func (p *process) send(kind, text string) error {
	p.writes.Lock()
	defer p.writes.Unlock()
	if err := p.in.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return err
	}
	if err := json.NewEncoder(p.in).Encode(map[string]string{"id": kind, "type": kind, "text": text}); err != nil {
		// A partial JSON line poisons this transport.
		p.in.Close()
		_ = p.killGroup()
		return err
	}
	return nil
}

func (p *process) killGroup() error {
	select {
	case <-p.exited:
		return nil
	default:
	}
	err := syscall.Kill(-p.PID(), syscall.SIGKILL)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}

func (p *process) Stop() error {
	// EOF tells keel to abort the session and close its resources.
	p.in.Close()
	select {
	case <-p.exited:
		return nil
	case <-time.After(p.grace):
		return p.killGroup()
	}
}

func (p *process) read(out *os.File, redact *strings.Replacer, emit func(core.Event)) {
	defer close(p.drained)
	defer out.Close()
	var sampling sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer sampling.Wait()
	defer cancel()
	timer := time.AfterFunc(p.startup, func() { _ = p.killGroup() })
	defer timer.Stop()
	sc := bufio.NewScanner(out)
	sc.Buffer(make([]byte, 64<<10), 64<<20)
	for sc.Scan() {
		event, err := decode(sc.Bytes())
		if err != nil {
			_ = p.killGroup()
			emit(core.Event{At: time.Now(), Type: "error", Text: "Invalid keel RPC response"})
			return
		}
		if event.Type == "" {
			continue
		}
		if event.Type == "ready" && timer.Stop() && p.atoll != nil {
			box := p.atoll.Sandbox(event.Session)
			sampling.Go(func() { p.sampleContainer(ctx, box) })
		}
		event.At = time.Now()
		event.Text = redactEvent(redact, event.Text)
		emit(event)
	}
	if sc.Err() != nil {
		_ = p.killGroup()
		emit(core.Event{At: time.Now(), Type: "error", Text: "Cannot read keel RPC stream"})
	}
}

// Only scan for credentials. Personal data can be part of the requested output.
var credentials = sync.OnceValue(func() *veil.Scanner {
	scanner, err := veil.NewScanner(veil.Secrets()...)
	if err != nil {
		panic(err)
	}
	return scanner
})

func redactEvent(known *strings.Replacer, text string) string {
	if text == "" {
		return ""
	}
	return credentials().Replace(known.Replace(text), func(veil.Match) string { return "[redacted]" })
}

func sessionKey(id string, cfg core.Config, bound bool) string {
	key := id + "\x00" + cfg.Workspace + "\x00" + cfg.Model
	if bound {
		key += "\x00" + cfg.BerthMachineID
	}
	return fmt.Sprintf("fleet-%x", sha256.Sum256([]byte(key)))
}

// command keeps unbound sessions on the standard Keel CLI. Never enable
// general MCP discovery: an untrusted workspace could configure a local
// command. A bound session uses a fixed SDK tool set in a Fleet subprocess.
func command(binary, home, id string, cfg core.Config, bound bool) (*exec.Cmd, time.Duration, time.Duration, error) {
	// No RPC resume: interrupted tool calls must not be replayed on restart.
	session := sessionKey(id, cfg, bound)
	if cfg.Template != "" || bound {
		self, err := os.Executable()
		if err != nil {
			return nil, 0, 0, err
		}
		if cfg.Template != "" {
			cmd := exec.Command(self, "sandbox", cfg.Template, cfg.Model)
			cmd.Dir = home
			return cmd, 90 * time.Second, 11 * time.Second, nil
		}
		cmd := exec.Command(self, "hosted", session, cfg.Model, cfg.Workspace)
		cmd.Dir = home
		return cmd, 25 * time.Second, 3 * time.Second, nil
	}
	args := []string{"rpc", "--session", session, "--model", cfg.Model,
		"--mode", "dontAsk", "--sandbox", "read-only", "--no-mcp", "--max-turns", "32"}
	for _, rule := range hosted.Denied() {
		args = append(args, "--deny", rule)
	}
	cmd := exec.Command(binary, args...)
	cmd.Dir = cfg.Workspace
	return cmd, 15 * time.Second, 2 * time.Second, nil
}

// attachBroker is called only after constructing the environment allowlist.
// No credential, signing key path or issuer is passed through argv or env.
func attachBroker(cmd *exec.Cmd, source seal.TokenSource, endpoint string) (func(), error) {
	if source == nil {
		return func() {}, nil
	}
	parent, child, err := hosted.SocketPair()
	if err != nil {
		return nil, err
	}
	cmd.ExtraFiles = []*os.File{child}
	cmd.Env = append(cmd.Env, "FLEET_BERTH_URL="+endpoint)
	ctx, cancel := context.WithCancel(context.Background())
	go hosted.ServeTokens(ctx, parent, source)
	return func() { cancel(); parent.Close() }, nil
}
