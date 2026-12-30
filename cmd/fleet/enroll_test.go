package main

import (
	"bytes"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/luminyra/fleet/internal/identity"
	"github.com/luminyra/seal"
	ward "github.com/luminyra/ward/sdk/go"
)

const (
	agentID   = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	ownerID   = "0190a1b2-0000-7000-8000-000000000001"
	machineID = "machine_0190a1b2-0000-7000-8000-0000000000a1"
)

func TestEnrollWard(t *testing.T) {
	for _, create := range []bool{false, true} {
		t.Run(fmt.Sprintf("create=%v", create), func(t *testing.T) {
			dir := t.TempDir()
			if err := os.Chmod(dir, 0700); err != nil {
				t.Fatal(err)
			}
			code := "enroll_" + strings.Repeat("a", 43)
			secret := "sk_" + strings.Repeat("b", 43)
			var tokens atomic.Int32
			var verifier atomic.Pointer[seal.Verifier]
			mux := http.NewServeMux()
			mux.HandleFunc("POST /v1/machines", func(w http.ResponseWriter, r *http.Request) {
				var req map[string]string
				if !create || r.Header.Get("Authorization") != "Bearer "+secret || json.NewDecoder(r.Body).Decode(&req) != nil || req["ownerUserId"] != ownerID || req["kind"] != "agent" || len(req) != 3 {
					t.Error("invalid Ward provisioning request")
				}
				fmt.Fprintf(w, `{"machineId":%q,"kind":"agent","ownerUserId":%q}`, machineID, ownerID)
			})
			mux.HandleFunc("POST /v1/machines/"+machineID+":createEnrollmentCode", func(w http.ResponseWriter, r *http.Request) {
				if !create || r.Header.Get("Authorization") != "Bearer "+secret {
					t.Error("unexpected code request")
				}
				fmt.Fprintf(w, `{"code":%q}`, code)
			})
			mux.HandleFunc("POST /v1/machines:enroll", func(w http.ResponseWriter, r *http.Request) {
				var body struct{ Code, PublicKey, Name string }
				if r.Header.Get("Authorization") != "" || json.NewDecoder(r.Body).Decode(&body) != nil || body.Code != code || body.Name != "Fleet "+agentID {
					t.Error("invalid enrollment request")
					return
				}
				block, _ := pem.Decode([]byte(body.PublicKey))
				if block == nil || block.Type != "PUBLIC KEY" {
					t.Error("expected public key")
					return
				}
				public, err := x509.ParsePKIXPublicKey(block.Bytes)
				if err != nil {
					t.Error(err)
					return
				}
				kid, err := ward.MachineKeyID(public)
				if err != nil {
					t.Error(err)
					return
				}
				v, err := seal.NewVerifier(seal.VerifierConfig{Issuer: machineID, Audience: []string{"http://" + r.Host + "/oauth2/token"}, Algorithms: []string{"ES256"}, Keys: seal.StaticKeys(map[string]any{kid: public})})
				if err != nil {
					t.Error(err)
					return
				}
				verifier.Store(v)
				fmt.Fprintf(w, `{"machine":{"machineId":%q},"keyId":%q}`, machineID, kid)
			})
			mux.HandleFunc("POST /oauth2/token", func(w http.ResponseWriter, r *http.Request) {
				tokens.Add(1)
				if r.Header.Get("Authorization") != "" || r.FormValue("client_id") != machineID || r.FormValue("grant_type") != "client_credentials" {
					t.Error("unexpected grant")
				}
				c, err := verifier.Load().Verify(r.Context(), r.FormValue("client_assertion"))
				if err != nil || c.Subject != machineID {
					t.Error("invalid machine assertion")
				}
				_, _ = io.WriteString(w, `{"access_token":"machine-access","token_type":"Bearer","expires_in":300}`)
			})
			server := httptest.NewServer(mux)
			defer server.Close()
			t.Setenv("FLEET_BERTH_ISSUER", server.URL)
			args := []string{"-data", dir, "-agent", agentID}
			credential := code
			if create {
				args = append(args, "-owner", ownerID)
				credential = secret
			}
			var out bytes.Buffer
			if err := enroll(t.Context(), args, strings.NewReader(credential+"\n"), &out); err != nil || out.String() != machineID+"\n" {
				t.Fatalf("enrollment error: %v", err)
			}
			if err := enroll(t.Context(), args, strings.NewReader(credential), io.Discard); err == nil {
				t.Fatal("duplicate enrollment replaced key")
			}
			path := filepath.Join(dir, ".berth", agentID+".json")
			info, err := os.Stat(path)
			if err != nil || info.Mode().Perm() != 0600 {
				t.Fatal("key mode")
			}
			raw, err := os.ReadFile(path)
			if err != nil || bytes.Contains(raw, []byte(code)) || bytes.Contains(raw, []byte(secret)) {
				t.Fatal("unexpected credential persistence")
			}
			bindings, err := identity.BerthBindings(dir)
			if err != nil || len(bindings) != 1 || bindings[agentID] != machineID {
				t.Fatal("invalid worker advertisement", err)
			}
			src, err := identity.Berth(dir, agentID, machineID)
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if tok, err := src.Token(t.Context()); err != nil || tok != "machine-access" {
					t.Fatal("cannot retrieve authenticated token")
				}
			}
			if tokens.Load() != 1 {
				t.Fatal("repeated token request")
			}
			reject := func(a, id string) {
				t.Helper()
				if _, err := identity.Berth(dir, a, id); err == nil {
					t.Fatal("unexpected access to binding")
				}
			}
			reject(agentID, ward.MachinePrefix+ownerID)
			reject("../"+agentID, machineID)
			other := strings.Repeat("B", 26)
			if err = os.WriteFile(filepath.Join(dir, ".berth", other+".json"), raw, 0600); err != nil {
				t.Fatal(err)
			}
			reject(other, machineID)
			t.Setenv("FLEET_BERTH_ISSUER", "https://other.invalid")
			reject(agentID, machineID)
			t.Setenv("FLEET_BERTH_ISSUER", server.URL)
			if err = os.Chmod(path, 0644); err != nil {
				t.Fatal(err)
			}
			reject(agentID, machineID)
		})
	}
}

func TestEnrollWardFailure(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	const code = "enroll_not_for_logs"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/machines:enroll" {
			t.Error("followed a redirect")
		}
		w.Header().Set("Location", "/other")
		w.WriteHeader(http.StatusTemporaryRedirect)
		fmt.Fprintf(w, `{"detail":%q}`, code)
	}))
	defer server.Close()
	t.Setenv("FLEET_BERTH_ISSUER", server.URL)
	args := []string{"-data", dir, "-agent", agentID}
	for range 2 {
		var out bytes.Buffer
		if err := enroll(t.Context(), args, strings.NewReader(code), &out); err == nil || strings.Contains(err.Error(), code) || out.Len() != 0 {
			t.Fatal("failed enrollment leaked or succeeded")
		}
		if _, err := os.Stat(filepath.Join(dir, ".berth", agentID+".json")); !os.IsNotExist(err) {
			t.Fatal("failed enrollment left a key")
		}
	}
}
