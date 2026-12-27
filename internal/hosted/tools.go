// Package hosted supports Fleet's trusted Keel subprocesses. Only ordinary
// agents may receive the local read-only tools.
package hosted

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/luminyra/keel"
	"github.com/luminyra/keel/tools"
)

// Denied is shared by the CLI and SDK paths.
func Denied() []string {
	return []string{"Bash", "WebFetch", "Write", "Edit", "apply_patch",
		"Read(.*)", "Read(*.key)", "Read(*.pem)", "Read(id_rsa*)", "Read(id_ed25519*)",
		"Read(credentials*)", "Read(secrets*)"}
}

// Policy preserves Keel's workspace boundary. Only the trusted adapter
// registers tools under mcp__berth__; Berth checks each request again.
func Policy() keel.Policy {
	p := keel.Policy{Mode: keel.ModeDontAsk}
	for _, name := range Denied() {
		rule, err := keel.ParseRule(keel.Deny, name)
		if err != nil {
			panic(err)
		}
		p.Rules = append(p.Rules, rule)
	}
	p.Rules = append(p.Rules, keel.Rule{Tool: "mcp__berth__*", Effect: keel.Allow})
	return p
}

// Tools deliberately skips project settings, hooks and custom MCP servers.
func Tools(ctx context.Context, workspace string) ([]keel.Tool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	clean, err := filepath.EvalSymlinks(workspace)
	if err != nil || !filepath.IsAbs(workspace) || clean != workspace {
		return nil, errors.New("invalid Keel workspace")
	}
	info, err := os.Stat(clean)
	if err != nil || !info.IsDir() {
		return nil, errors.New("unavailable Keel workspace")
	}
	o := tools.Options{Dir: clean}
	return []keel.Tool{tools.Read(o), tools.Glob(o), tools.Grep(o)}, nil
}
