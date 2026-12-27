package manager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"

	"github.com/luminyra/fleet/internal/core"
)

const catalog = "agents.json"

// New restores only definitions. No process is launched until an explicit action.
func New(dataDir string, start core.Start) (*Manager, error) {
	return Open(context.Background(), dataDir, start, nil)
}

// Open uses the hub's PostgreSQL session when configured. The first
// initialization imports the file without modifying it.
func Open(ctx context.Context, dataDir string, start core.Start, hub Coordinator) (*Manager, error) {
	if err := os.MkdirAll(dataDir, 0700); err != nil {
		return nil, err
	}
	m := &Manager{dir: dataDir, start: start, agents: make(map[string]*entry)}
	var configs definitions
	var err error
	if hub != nil && hub.Catalog() != nil {
		m.pg = &postgresCatalog{hub: hub}
		configs, err = m.pg.load(ctx, dataDir)
	} else {
		configs, err = readFile(dataDir)
	}
	if err != nil {
		return nil, err
	}
	for id, c := range configs {
		m.agents[id] = &entry{ID: id, Config: c, Status: "stopped"}
	}
	return m, nil
}

type definitions map[string]core.Config

func readFile(dataDir string) (definitions, error) {
	b, err := os.ReadFile(filepath.Join(dataDir, catalog))
	if errors.Is(err, os.ErrNotExist) {
		return definitions{}, nil
	}
	if err != nil {
		return nil, err
	}
	var configs definitions
	if err := json.Unmarshal(b, &configs); err != nil {
		return nil, fmt.Errorf("load agents: %w", err)
	}
	return configs, configs.validate()
}

var ErrMachineAssigned = errors.New("Berth machine already assigned")

var validID = regexp.MustCompile("^[A-Z2-7]{26,}$")

func (configs definitions) validate() error {
	if configs == nil {
		return errors.New("invalid agent catalog")
	}
	machines := map[string]bool{}
	for id, c := range configs {
		if !c.ValidBerthMachine() {
			return errors.New("invalid Berth machine ID")
		}
		if machine := c.BerthMachineID; machine != "" {
			if machines[machine] {
				return ErrMachineAssigned
			}
			machines[machine] = true
		}
		if !validID.MatchString(id) {
			return errors.New("invalid agent id in catalog")
		}
	}
	return nil
}

// save atomically publishes the next catalog before changing live state.
// Config is deliberately the only persisted field, excluding conversation data.
func (m *Manager) save(ctx context.Context, id string, c *core.Config) error {
	if c != nil && c.BerthMachineID != "" {
		if !c.ValidBerthMachine() {
			return errors.New("invalid Berth machine ID")
		}
		for other, a := range m.agents {
			if other != id && a.BerthMachineID == c.BerthMachineID {
				return ErrMachineAssigned
			}
		}
	}
	if m.pg != nil {
		return m.pg.save(ctx, id, c, m.agents[id] != nil)
	}
	configs := make(definitions, len(m.agents))
	for k, a := range m.agents {
		configs[k] = a.Config
	}
	if c == nil {
		delete(configs, id)
	} else {
		configs[id] = *c
	}
	f, err := os.CreateTemp(m.dir, ".agents-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := json.NewEncoder(f).Encode(configs); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), filepath.Join(m.dir, catalog))
}
