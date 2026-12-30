// Package identity keeps Fleet worker and Atoll credentials independent.
package identity

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/luminyra/seal"
	"github.com/luminyra/veto"
	ward "github.com/luminyra/ward/sdk/go"
)

type static string

func (s static) Token(context.Context) (string, error) { return string(s), nil }

// AtollEnv is the only infrastructure credential set forwarded to the
// sandbox helper. Neither worker nor database credentials belong there.
func AtollEnv() []string {
	return []string{"FLEET_ATOLL_URL", "FLEET_ATOLL_TOKEN", "FLEET_ATOLL_ISSUER", "FLEET_ATOLL_MACHINE_ID", "FLEET_ATOLL_KEY_FILE"}
}

func ValidateAtoll() error             { _, err := Atoll(); return err }
func Atoll() (seal.TokenSource, error) { return source("FLEET_ATOLL_", os.Getenv("FLEET_ATOLL_TOKEN")) }
func Worker(token string) (seal.TokenSource, error) {
	if token != "" && len(token) < 32 {
		return nil, errors.New("short worker token")
	}
	return source("FLEET_WORKER_", token)
}

// Endpoint permits HTTPS or local test HTTP, without query, credentials or fragment.
func Endpoint(raw string) bool {
	return veto.HTTPS(veto.Loopback)(raw) == nil && !strings.ContainsAny(raw, "?#")
}

func source(prefix, token string) (seal.TokenSource, error) {
	issuer, id, path := os.Getenv(prefix+"ISSUER"), os.Getenv(prefix+"MACHINE_ID"), os.Getenv(prefix+"KEY_FILE")
	if token != "" && issuer == "" && id == "" && path == "" {
		return static(token), nil
	}
	if token != "" || !Endpoint(issuer) || !ward.IsMachineID(id) || !filepath.IsAbs(path) {
		return nil, errors.New("configure either " + prefix + "TOKEN or a Ward machine with ISSUER, MACHINE_ID and absolute KEY_FILE")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.New("cannot open Ward machine key")
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 64<<10 {
		return nil, errors.New("Ward machine key must be a private file (0600)")
	}
	raw, err := io.ReadAll(io.LimitReader(f, 64<<10))
	if err != nil {
		return nil, errors.New("cannot read Ward machine key")
	}
	key, err := ward.ParseMachineKey(raw)
	clear(raw)
	if err != nil {
		return nil, errors.New("invalid Ward machine key")
	}
	return ward.NewMachineTokens(ward.MachineConfig{Issuer: issuer, MachineID: id, Key: key, Client: &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}})
}

// WorkerVerifier is scoped to one Ward app, independent of the admin app.
func WorkerVerifier() (*ward.Verifier, error) {
	issuer, app := os.Getenv("FLEET_WORKER_ISSUER"), os.Getenv("FLEET_WORKER_APP")
	if !Endpoint(issuer) || strings.TrimSpace(app) == "" {
		return nil, errors.New("Ward workers require FLEET_WORKER_ISSUER and FLEET_WORKER_APP")
	}
	return ward.NewVerifier(ward.VerifierConfig{Issuer: issuer, Apps: []string{app}})
}
