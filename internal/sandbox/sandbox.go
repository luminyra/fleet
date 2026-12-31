// Package sandbox runs Fleet's Keel SDK children. A session uses either
// Atoll tools for one lease or read-only tools for a local workspace.
// Only Fleet can connect a Berth client. No project configuration is loaded.
package sandbox

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	atoll "github.com/luminyra/atoll/sdk/go"
	"github.com/luminyra/atoll/tools"
	"github.com/luminyra/fleet/internal/berth"
	"github.com/luminyra/fleet/internal/hosted"
	"github.com/luminyra/fleet/internal/identity"
	"github.com/luminyra/keel"
)

// Run serves one subprocess. Closing stdin also cancels a pending Create.
// The caller owns the streams and closes stdin when this child exits.
func Run(ctx context.Context, template, ref string, in io.Reader, out io.Writer) error {
	return runSandbox(ctx, template, ref, in, out, berth.Tools)
}

type discovery func(context.Context, func(kind, text string)) ([]keel.Tool, func(), error)

func runSandbox(ctx context.Context, template, ref string, in io.Reader, out io.Writer, discover discovery) (result error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	rpc := newStream(out, cancel)
	var id string
	defer func() {
		if result != nil {
			rpc.notice("sandbox.failed", id, result.Error())
		}
	}()
	source, err := identity.Atoll()
	if err != nil || template == "" {
		return errors.New("missing Atoll credentials or template")
	}
	client, err := atoll.New(atoll.Config{
		URL:   os.Getenv("FLEET_ATOLL_URL"),
		Token: source.Token,
		Retry: 4 * time.Second,
	})
	if err != nil {
		return errors.New("invalid Atoll configuration")
	}
	m, err := resolve(ref, os.Getenv(UserEnv))
	if err != nil {
		return err
	}

	cmds := make(chan command)
	go readCommands(ctx, in, cmds, cancel)
	// Discover before allocating a lease. Neither the credential channel nor
	// the server address is part of an Atoll order, command or tool environment.
	plugins, closePlugins, err := rpc.plugins(ctx, discover)
	if err != nil {
		return err
	}
	defer closePlugins()
	rpc.notice("sandbox.creating", "", "Requesting Atoll sandbox")
	// Reserve time for the SDK to stop a lease even when startup times out.
	startup, finish := context.WithTimeout(ctx, 60*time.Second)
	defer finish()
	box, err := client.Create(startup, atoll.Order{Template: template})
	if err != nil {
		return errors.New("Atoll sandbox creation failed")
	}
	id = box.ID()
	defer func() {
		stop, end := context.WithTimeout(context.WithoutCancel(ctx), 6*time.Second)
		defer end()
		if err := box.Stop(stop); err != nil {
			result = errors.Join(result, errors.New("Atoll release unconfirmed; check lease expiry"))
		} else {
			rpc.notice("sandbox.released", id, "Atoll accepted sandbox release")
		}
	}()
	rpc.notice("sandbox.created", id, "Atoll sandbox created")
	// Initialize only inside the container. No host directory is mounted or copied.
	cmd, err := box.Start(startup, atoll.Run{Command: "mkdir -p /work", Timeout: 10 * time.Second})
	if err != nil {
		return errors.New("Atoll workspace command failed")
	}
	done, err := cmd.Wait(startup)
	if err != nil || done.State != atoll.CommandSucceeded {
		return errors.New("Atoll workspace unavailable")
	}
	info, err := box.Info(startup)
	if err != nil || info.State != atoll.Running {
		return errors.New("Atoll sandbox not running")
	}
	finish()

	agent := keel.Agent{
		Model: m, Dir: "/work", MaxTurns: 32,
		System: "Work only in this ephemeral Atoll sandbox. Your working directory is /work.",
		Tools:  append(tools.All(tools.Options{Sandbox: box}), plugins...),
		// Atoll owns shell and file isolation. Berth checks permissions and
		// approvals on every call using the bound machine identity.
		Policy: keel.Policy{Mode: keel.ModeBypass},
	}
	return serve(ctx, rpc, cmds, agent, id, box, info)
}

// RunHosted serves a local, read-only Keel session with Berth. Its history
// belongs to this agent's private HOME and its machine-scoped session ID.
func RunHosted(ctx context.Context, id, ref, workspace string, in io.Reader, out io.Writer) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	rpc := newStream(out, cancel)
	cmds := make(chan command)
	go readCommands(ctx, in, cmds, cancel)
	home := os.Getenv("HOME")
	if !filepath.IsAbs(home) || !filepath.IsAbs(workspace) || os.Getenv("FLEET_BERTH_URL") == "" {
		return errors.New("missing hosted session configuration")
	}
	m, err := Resolve(ref)
	if err != nil {
		return err
	}
	local, err := hosted.Tools(ctx, workspace)
	if err != nil {
		return errors.New("cannot initialize read-only workspace")
	}
	plugins, closePlugins, err := rpc.plugins(ctx, berth.Tools)
	if err != nil {
		return err
	}
	defer closePlugins()
	agent := keel.Agent{
		Model: m, Dir: workspace, MaxTurns: 32,
		System: "Use only the read-only workspace and the available Berth tools.",
		Tools:  append(local, plugins...),
		Policy: hosted.Policy(),
		Store:  keel.NewFileStore(filepath.Join(home, "sessions")),
	}
	return serve(ctx, rpc, cmds, agent, id, nil, atoll.Info{})
}

func (rpc *stream) plugins(ctx context.Context, discover discovery) ([]keel.Tool, func(), error) {
	plugins, closePlugins, err := discover(ctx, func(kind, text string) { rpc.notice(kind, "", text) })
	if err != nil {
		rpc.notice("berth.failed", "", "")
		return nil, nil, errors.New("Berth discovery failed")
	}
	if closePlugins == nil {
		closePlugins = func() {}
	}
	// Keel indexes tools by name. Never allow a remote tool to replace a
	// workspace or container tool, even if discovery returns a malformed list.
	for _, tool := range plugins {
		name := tool.Spec().Name
		suffix, ok := strings.CutPrefix(name, "mcp__berth__")
		if !ok || suffix == "" {
			closePlugins()
			return nil, nil, errors.New("invalid Berth tool name")
		}
	}
	return plugins, closePlugins, nil
}

func serve(ctx context.Context, rpc *stream, cmds <-chan command, agent keel.Agent, id string, box *atoll.Sandbox, info atoll.Info) error {
	session, err := agent.Open(ctx, id)
	if err != nil {
		return errors.New("cannot open Keel session")
	}
	unsubscribe := session.Subscribe(rpc.forward)
	defer unsubscribe()
	var active *keel.Run
	defer func() {
		session.Abort()
		if active != nil {
			// Let the tool confirm cancellation before closing the broker.
			timeout, cancel := context.WithTimeout(context.WithoutCancel(ctx), berth.CancelTimeout+500*time.Millisecond)
			defer cancel()
			_, _ = active.Wait(timeout)
		}
	}()
	rpc.write(frame{"type": "ready", "ok": true, "data": frame{"session": id}})
	var check *time.Timer
	var poll <-chan time.Time
	if box != nil {
		check = time.NewTimer(untilCheck(info))
		defer check.Stop()
		poll = check.C
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-poll:
			leaseCtx, stop := context.WithTimeout(ctx, 5*time.Second)
			info, err = box.Info(leaseCtx)
			stop()
			if ctx.Err() != nil {
				return nil
			}
			if err != nil || info.State != atoll.Running || (!info.ExpiresAt.IsZero() && !info.ExpiresAt.After(time.Now())) {
				return errors.New("Atoll lease expired, ended or unavailable")
			}
			check.Reset(untilCheck(info))
		case c := <-cmds:
			ok := true
			switch c.Type {
			case "prompt":
				if session.Busy() {
					ok = false
				} else {
					active, err = session.Submit(ctx, keel.Input{Text: c.Text})
					ok = err == nil
				}
			case "abort":
				session.Abort()
			default:
				ok = false
			}
			rpc.write(frame{"type": "response", "id": c.ID, "ok": ok})
		}
	}
}

func untilCheck(info atoll.Info) time.Duration {
	const interval = 15 * time.Second
	if info.ExpiresAt.IsZero() {
		return interval
	}
	return min(interval, time.Until(info.ExpiresAt))
}
