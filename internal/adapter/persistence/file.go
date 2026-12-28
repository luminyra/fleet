// Package persistence implements Fleet's outbound catalog, Wake audit, and
// one-shot job record persistence adapters.
package persistence

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/luminyra/fleet/internal/domain/agent"
)

const catalogFileName = "agents.json"

// ReadCatalogFile loads and validates the local JSON agent catalog from dataDir.
// A missing file is treated as an empty catalog.
func ReadCatalogFile(dataDir string) (agent.Definitions, error) {
	b, err := os.ReadFile(filepath.Join(dataDir, catalogFileName))
	if errors.Is(err, os.ErrNotExist) {
		return agent.Definitions{}, nil
	}
	if err != nil {
		return nil, err
	}
	var configs agent.Definitions
	if err := json.Unmarshal(b, &configs); err != nil {
		return nil, fmt.Errorf("load agents: %w", err)
	}
	return configs, configs.Validate()
}

// WriteCatalogFile atomically publishes configs to agents.json in dataDir via
// temp-file write, fsync, and rename.
func WriteCatalogFile(dataDir string, configs agent.Definitions) error {
	f, err := os.CreateTemp(dataDir, ".agents-*")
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
	return os.Rename(f.Name(), filepath.Join(dataDir, catalogFileName))
}
