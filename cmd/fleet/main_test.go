package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/luminyra/fleet/internal/api"
)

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
