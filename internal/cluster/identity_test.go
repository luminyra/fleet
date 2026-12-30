package cluster

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/identity"
	"github.com/luminyra/seal"
	ward "github.com/luminyra/ward/sdk/go"
)

func TestWardWorker(t *testing.T) {
	const machine = "machine_f74facdb-3d21-479d-b2f3-581d68704d11"
	signerKey, err := seal.GenerateKey("ES256")
	if err != nil {
		t.Fatal(err)
	}
	ring, err := seal.NewKeyRing(signerKey)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /.well-known/jwks.json", ring.Handler(time.Minute))
	issuer := httptest.NewServer(mux)
	defer issuer.Close()
	signer, err := seal.NewSigner(seal.SignerConfig{Issuer: issuer.URL, Keys: ring, Type: seal.AccessTokenType})
	if err != nil {
		t.Fatal(err)
	}
	sign := func(subject, app string) string {
		token, err := signer.Sign(t.Context(), seal.Token{Subject: subject, Audience: []string{app}})
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	access := sign(machine, "fleet-workers")
	var requests atomic.Int32
	mux.HandleFunc("POST /oauth2/token", func(w http.ResponseWriter, r *http.Request) {
		if r.FormValue("client_id") != machine || r.FormValue("client_assertion") == "" {
			w.WriteHeader(401)
			return
		}
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"access_token":%q,"expires_in":300,"token_type":"Bearer"}`, access)
	})
	key, _, err := ward.GenerateMachineKey()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := ward.MarshalMachineKey(key)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "identity.pem")
	if err := os.WriteFile(file, raw, 0600); err != nil {
		t.Fatal(err)
	}
	for _, prefix := range []string{"FLEET_WORKER_", "FLEET_ATOLL_"} {
		t.Setenv(prefix+"MACHINE_ID", machine)
		t.Setenv(prefix+"ISSUER", issuer.URL)
		t.Setenv(prefix+"KEY_FILE", file)
	}
	t.Setenv("FLEET_ATOLL_TOKEN", "")
	t.Setenv("FLEET_WORKER_APP", "fleet-workers")
	tokens := map[string]string{"east": machine, "west": strings.Repeat("a", 32)}
	identify, err := workerAuth(tokens)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ token, node string }{
		{access, "east"}, {tokens["west"], "west"}, {machine, ""}, {sign("user", "fleet-workers"), ""},
		{sign("machine_other", "fleet-workers"), ""}, {sign(machine, "wrong-app"), ""},
	} {
		r := httptest.NewRequest("POST", "/v1/exchange", nil)
		r.Header.Set("Authorization", "Bearer "+tc.token)
		got, err := identify(r)
		if got != tc.node || (err != nil) != (tc.node == "") {
			t.Fatalf("node=%q want=%q err=%v", got, tc.node, err)
		}
	}
	hub, err := New(tokens)
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	srv := httptest.NewServer(hub)
	defer srv.Close()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, srv.URL, "", core.Node{Capacity: 1, Models: []string{"demo"}}, func(string, core.Config, func(core.Event)) (core.Process, error) {
			return nil, errors.New("no job expected")
		})
	}()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	for end := time.Now().Add(8 * time.Second); !hub.Nodes()[0].Online; time.Sleep(25 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("Ward machine did not register")
		}
	}
	if requests.Load() != 1 {
		t.Fatal("unexpected worker token count")
	}
	source, err := identity.Atoll()
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if token, err := source.Token(t.Context()); err != nil || token != access {
			t.Fatal("Atoll machine token unavailable")
		}
	}
	if requests.Load() != 2 {
		t.Fatal("machine token cache not reused")
	}
	if _, err := identity.Worker(tokens["west"]); err == nil {
		t.Fatal("mixed credentials accepted")
	}
	if err := os.Chmod(file, 0644); err != nil {
		t.Fatal(err)
	}
	if identity.ValidateAtoll() == nil {
		t.Fatal("exposed machine key accepted")
	}
	t.Setenv("FLEET_WORKER_APP", "")
	if _, err := workerAuth(tokens); err == nil {
		t.Fatal("unscoped verifier")
	}
}
