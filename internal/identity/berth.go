package identity

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"
	"uuid"

	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/seal"
	"github.com/luminyra/trans"
	ward "github.com/luminyra/ward/sdk/go"
)

// The agent home is visible to Keel. Keep the signing key outside it,
// on the execution host only, never in a launch payload or the catalog.
type berthKey struct {
	Agent   string `json:"agent"`
	Machine string `json:"machine"`
	Issuer  string `json:"issuer"`
	PEM     []byte `json:"pem"`
}

var fleetID = regexp.MustCompile("^[A-Z2-7]{26,64}$")

func validMachine(id string) bool {
	return id != "" && (core.Config{BerthMachineID: id}).ValidBerthMachine()
}

func keyLocation(dataDir, agent string, create bool) (string, string, error) {
	issuer := strings.TrimSuffix(os.Getenv("FLEET_BERTH_ISSUER"), "/")
	if !Endpoint(issuer) {
		return "", "", errors.New("configure HTTPS or loopback FLEET_BERTH_ISSUER")
	}
	if !filepath.IsAbs(dataDir) || !fleetID.MatchString(agent) {
		return "", "", errors.New("expected an absolute Fleet data directory and a Fleet agent ID")
	}
	dir := filepath.Join(dataDir, ".berth")
	for _, name := range []string{dataDir, dir} {
		if create && name == dir {
			if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
				return "", "", err
			}
		}
		info, err := os.Lstat(name)
		if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
			return "", "", errors.New("Fleet data and .berth must be private directories owned by this account; run fleet enroll on the execution host")
		}
	}
	return filepath.Join(dir, agent+".json"), issuer, nil
}

func wardClient() *http.Client {
	return &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

// EnrollBerth exchanges a one-time code for an execution-host key. With
// an owner, use a Ward backend credential to issue that code for a new agent.
func EnrollBerth(ctx context.Context, dataDir, agent, owner, secret string) (string, error) {
	path, issuer, err := keyLocation(dataDir, agent, true)
	if err != nil {
		return "", err
	}
	if owner != "" {
		id, err := uuid.Parse(owner)
		if err != nil || id.String() != owner || !strings.HasPrefix(secret, "sk_") {
			return "", errors.New("expected a Ward owner UUID and app secret key")
		}
	} else if !strings.HasPrefix(secret, "enroll_") {
		return "", errors.New("expected a Ward enrollment code")
	}
	key, _, err := ward.GenerateMachineKey()
	if err != nil {
		return "", err
	}
	raw, err := ward.MarshalMachineKey(key)
	if err != nil {
		return "", err
	}
	defer clear(raw)
	// Reserve the binding before consuming any one-time code. A second
	// enrollment, including one racing this process, must not replace it.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", fmt.Errorf("cannot reserve Berth binding: %w", err)
	}
	saved := false
	defer func() {
		_ = f.Close()
		if !saved {
			_ = os.Remove(path)
		}
	}()
	client := wardClient()
	name := "Fleet " + agent
	code, expected := secret, ""
	if owner != "" {
		code, expected, err = createAgent(ctx, client, issuer, secret, owner, name)
		if err != nil {
			return "", err
		}
	}
	enrolled, err := ward.EnrollMachine(ctx, client, issuer, code, key, name)
	kid, keyErr := ward.MachineKeyID(key.Public())
	if err != nil || keyErr != nil || enrolled.KeyID != kid || !validMachine(enrolled.MachineID) || expected != "" && expected != enrolled.MachineID {
		if expected != "" {
			return "", fmt.Errorf("Ward enrollment failed for new machine %s; check its keys before retrying", expected)
		}
		return "", errors.New("Ward enrollment failed; check the code and issuer")
	}
	binding := berthKey{Agent: agent, Machine: enrolled.MachineID, Issuer: issuer, PEM: raw}
	if json.NewEncoder(f).Encode(binding) != nil || f.Sync() != nil || f.Close() != nil {
		return "", fmt.Errorf("cannot save Ward binding; revoke key %s of %s before retrying", kid, enrolled.MachineID)
	}
	saved = true
	return enrolled.MachineID, nil
}

func createAgent(ctx context.Context, client *http.Client, issuer, secret, owner, name string) (string, string, error) {
	var m struct {
		MachineID   string
		OwnerUserID string
		Kind        string
	}
	err := wardPost(ctx, client, issuer+"/v1/machines", secret, map[string]string{"kind": "agent", "displayName": name, "ownerUserId": owner}, &m)
	if err != nil {
		return "", "", fmt.Errorf("create Ward machine: %w", err)
	}
	if !validMachine(m.MachineID) || m.OwnerUserID != owner || m.Kind != "agent" {
		return "", "", errors.New("unexpected Ward machine identity")
	}
	expected := m.MachineID
	var enrollment struct{ Code string }
	if err = wardPost(ctx, client, issuer+"/v1/machines/"+expected+":createEnrollmentCode", secret, map[string]string{}, &enrollment); err != nil || !strings.HasPrefix(enrollment.Code, "enroll_") {
		return "", "", fmt.Errorf("machine %s was created; issue a new enrollment code in Ward", expected)
	}

	return enrollment.Code, expected, nil
}

// Only the two provisioning requests authenticate as the Ward backend.
// Response bodies may contain secrets and are never included in errors.
func wardPost(ctx context.Context, client *http.Client, url, secret string, body map[string]string, out any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+secret)
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return errors.New("Ward is unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("Ward returned HTTP %d", resp.StatusCode)
	}
	response := trans.JSONBody{MaxBytes: 64 << 10}
	if response.Decode(resp.Body, out) != nil {
		return errors.New("invalid Ward response")
	}
	return nil
}

// Berth returns only a source for the exact host enrollment. A public
// machine ID from the control plane is not itself a credential.
func Berth(dataDir, agent, machine string) (seal.TokenSource, error) {
	b, err := loadBinding(dataDir, agent)
	if err != nil {
		return nil, err
	}
	defer clear(b.PEM)
	if b.Machine != machine {
		return nil, errors.New("Berth enrollment does not match machine")
	}
	key, err := ward.ParseMachineKey(b.PEM)
	if err != nil {
		return nil, errors.New("invalid Berth machine key")
	}
	return ward.NewMachineTokens(ward.MachineConfig{Issuer: b.Issuer, MachineID: machine, Key: key, Client: wardClient()})
}

// BerthBindings advertises public placement metadata only. Recheck the
// actual binding and parse its private key afresh at every launch.
func BerthBindings(dataDir string) (map[string]string, error) {
	entries, err := os.ReadDir(filepath.Join(dataDir, ".berth"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	out := make(map[string]string)
	for _, entry := range entries {
		agent, ok := strings.CutSuffix(entry.Name(), ".json")
		if !ok || !fleetID.MatchString(agent) {
			continue
		}
		b, err := loadBinding(dataDir, agent)
		if err != nil {
			return nil, err
		}
		clear(b.PEM)
		out[agent] = b.Machine
	}
	return out, nil
}

func loadBinding(dataDir, agent string) (*berthKey, error) {
	path, issuer, err := keyLocation(dataDir, agent, false)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, errors.New("missing Berth key; run fleet enroll on the execution host")
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || info.Size() > 64<<10 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return nil, errors.New("expected a private 0600 Berth key owned by this account")
	}
	var b berthKey
	err = json.NewDecoder(io.LimitReader(f, 64<<10)).Decode(&b)
	if err != nil || !validMachine(b.Machine) || b.Agent != agent || b.Issuer != issuer {
		clear(b.PEM)
		return nil, errors.New("Berth enrollment does not match the agent, machine and issuer")
	}
	return &b, nil
}
