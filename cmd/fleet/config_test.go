package main

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/luminyra/sl"
)

func TestConfig(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "admin")
	secret := strings.Repeat("x", 32)
	if err := os.WriteFile(file, []byte(secret+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{"FLEET_TOKEN_FILE": file, "FLEET_LOG_LEVEL": "debug", "FLEET_LOG_FORMAT": "text"}
	lookup := func(k string) (string, bool) { v, ok := env[k]; return v, ok }
	cfg, err := loadConfig([]string{"-root", "/work", "-models", "anthropic/test"}, lookup)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Token != secret || cfg.Log.Format != sl.Text || cfg.Log.Level != slog.LevelDebug {
		t.Fatal("mounted secret or logging configuration not applied")
	}
	if cfg.Listen != "127.0.0.1:8742" || cfg.Capacity != 4 || cfg.Keel != "keel" || cfg.Root != "/work" || cfg.Models != "anthropic/test" {
		t.Fatal("command-line compatibility")
	}
	if _, err := loadConfig([]string{"extra"}, lookup); err == nil {
		t.Fatal("accepted positional argument")
	}
	env["FLEET_TOKEN"] = secret
	if _, err := loadConfig(nil, lookup); err == nil || strings.Contains(err.Error(), secret) {
		t.Fatal("failed to reject conflicting secret sources safely")
	}
}
