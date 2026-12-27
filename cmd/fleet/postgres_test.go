//go:build integration

package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/luminyra/cask/casktest"
	"github.com/luminyra/fleet/internal/api"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/manager"
)

// Use a disposable PostgreSQL database, never one shared by a running hub.
func TestPostgresLocal(t *testing.T) {
	dsn := os.Getenv("FLEET_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set FLEET_TEST_DATABASE_URL to a disposable PostgreSQL database")
	}
	dsn = casktest.URL(t, "FLEET_TEST_DATABASE_URL")
	var s api.Server
	mux := http.NewServeMux()
	hub, err := openHub(t.Context(), config{DatabaseURL: dsn}, &s, mux)
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	if s.Storage != "postgres" || s.Nodes != nil || !hub.Healthy(t.Context()) {
		t.Fatal("expected a healthy local PostgreSQL coordinator")
	}
	_, pattern := mux.Handler(httptest.NewRequest("POST", "/crew/v1/exchange", nil))
	if pattern != "" {
		t.Fatal("enabled worker endpoint without a worker configuration")
	}
	s.Manager, err = manager.Open(t.Context(), t.TempDir(), nil, hub)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Manager.Close()
	s.Models = []string{"anthropic/test"}
	if err := s.Validate(core.Config{Name: "remote", Model: s.Models[0], Node: "auto", Workspace: "."}); err == nil {
		t.Fatal("remote placement accepted without workers")
	}
}
