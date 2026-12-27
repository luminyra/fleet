package manager_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/manager"
)

func TestNew(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, content string
		wantErr       bool
	}{
		{"empty", "{}", false},
		{"partial", "{", true},
		{"unsafe id", `{"../bad":{}}`, true},
		{"null", "null", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			check(t, os.WriteFile(filepath.Join(dir, "agents.json"), []byte(tt.content), 0600))
			_, err := manager.New(dir, nil)
			if (err != nil) != tt.wantErr {
				t.Fatalf("New() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestCatalog(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	m, err := manager.New(dir, nil)
	check(t, err)
	a, err := m.Create(core.Config{Name: "old"})
	check(t, err)
	c := core.Config{Name: "build", Model: "local", Workspace: "/project", BerthMachineID: "machine_0190a1b2-0000-7000-8000-0000000000a1"}
	_, err = m.Update(a.ID, c)
	check(t, err)
	f, err := os.Stat(filepath.Join(dir, "agents.json"))
	check(t, err)
	if f.Mode().Perm()&0077 != 0 {
		t.Fatalf("public catalog %v", f.Mode())
	}
	check(t, m.Close())
	m, err = manager.New(dir, nil)
	check(t, err)
	got, err := m.Get(a.ID)
	check(t, err)
	if got.Config != c || got.Status != "stopped" {
		t.Fatal(got)
	}
	check(t, m.Delete(a.ID))
	if _, err := m.Get(a.ID); !errors.Is(err, manager.ErrNotFound) {
		t.Fatal(err)
	}
	m, err = manager.New(dir, nil)
	check(t, err)
	if len(m.List()) != 0 {
		t.Fatal("deleted agent restored")
	}
}

func TestFailedWritePreservesLiveConfig(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	m, err := manager.New(dir, nil)
	check(t, err)
	a, err := m.Create(core.Config{Name: "original"})
	check(t, err)
	path := filepath.Join(dir, "agents.json")
	check(t, os.Remove(path))
	check(t, os.Mkdir(path, 0700))
	if _, err := m.Update(a.ID, core.Config{Name: "new"}); err == nil {
		t.Fatal("expected save failure")
	}
	if err := m.Delete(a.ID); err == nil {
		t.Fatal("expected delete failure")
	}
	if got := m.List(); len(got) != 1 || got[0].Name != "original" {
		t.Fatal(got)
	}
}
