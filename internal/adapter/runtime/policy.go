package runtime

import (
	"errors"
	"os"
	"path/filepath"

	"github.com/luminyra/fleet/internal/application/agents"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/domain/agent"
)

var _ agents.Policy = (*Policy)(nil)

// Directory resolves existing directories before checking the operator's scope.
func Directory(path string) (string, error) {
	if !filepath.IsAbs(path) {
		return "", errors.New("workspace must be absolute")
	}
	p, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", errors.New("directory unavailable")
	}
	info, err := os.Stat(p)
	if err != nil || !info.IsDir() {
		return "", errors.New("directory unavailable")
	}
	return p, nil
}

// Policy bridges live coordinator configuration to the application's agents.Policy port.
type Policy struct {
	GetStorage   func() string
	GetRoot      func() string
	GetModels    func() []string
	GetTemplates func() []string
	GetNodes     func() func() []core.Node
}

func (p Policy) Storage() string {
	if p.GetStorage == nil {
		return ""
	}
	return p.GetStorage()
}

func (p Policy) Root() string {
	if p.GetRoot == nil {
		return ""
	}
	return p.GetRoot()
}

func (p Policy) Models() []string {
	if p.GetModels == nil {
		return nil
	}
	return p.GetModels()
}

func (p Policy) Templates() []string {
	if p.GetTemplates == nil {
		return nil
	}
	return p.GetTemplates()
}

func (p Policy) Nodes() ([]agent.Node, bool) {
	if p.GetNodes == nil {
		return nil, false
	}
	fn := p.GetNodes()
	if fn == nil {
		return nil, false
	}
	return ToDomainNodes(fn()), true
}

func (p Policy) ResolveLocalDir(path string) (string, error) {
	return Directory(path)
}
