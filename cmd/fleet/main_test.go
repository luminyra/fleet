package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/luminyra/fleet/internal/api"
)

func TestUntilLost(t *testing.T) {
	t.Parallel()
	lost, stopped := make(chan struct{}), 0
	run := untilLost(lost, func() error { stopped++; return nil })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(ctx); err != nil || stopped != 0 {
		t.Fatal("an ordinary shutdown is not a loss", err)
	}
	close(lost)
	if err := run(t.Context()); err == nil || stopped != 1 {
		t.Fatalf("got %v after %d stops", err, stopped)
	}
}

func TestWorkerPath(t *testing.T) {
	t.Parallel()
	root, err := api.Directory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(t.TempDir(), filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, path string
		ok         bool
	}{
		{"root", ".", true}, {"outside", "../", false}, {"absolute", root, false}, {"missing", "missing", false}, {"symlink outside", "link", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := workerPath(root, tc.path)
			if (err == nil) != tc.ok || (tc.ok && got != root) {
				t.Fatalf("path=%q err=%v", got, err)
			}
		})
	}
}
