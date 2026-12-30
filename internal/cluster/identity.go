package cluster

import (
	"errors"
	"net/http"
	"strings"

	"github.com/luminyra/crew"
	"github.com/luminyra/fleet/internal/identity"
	"github.com/luminyra/seal"
	ward "github.com/luminyra/ward/sdk/go"
)

// Machine IDs are public identifiers, never bearer credentials. Only an
// access token signed for the configured app can select a machine node.
func workerAuth(tokens map[string]string) (func(*http.Request) (string, error), error) {
	keys := map[[32]byte]string{}
	machines := map[string]string{}
	for node, value := range tokens {
		if len(value) < 32 || strings.TrimSpace(value) != value {
			return nil, errors.New("invalid worker credential")
		}
		if ward.IsMachineID(value) {
			if machines[value] != "" {
				return nil, errors.New("duplicate worker machine")
			}
			machines[value] = node
		} else {
			hash := seal.HashAPIKey(value)
			if keys[hash] != "" {
				return nil, errors.New("duplicate worker token")
			}
			keys[hash] = node
		}
	}
	var verifier *ward.Verifier
	if len(machines) > 0 {
		var err error
		verifier, err = identity.WorkerVerifier()
		if err != nil {
			return nil, err
		}
	}
	return func(r *http.Request) (string, error) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || token == "" || len(r.Header.Values("Authorization")) != 1 {
			return "", crew.ErrUnauthenticated
		}
		if node := keys[seal.HashAPIKey(token)]; node != "" {
			return node, nil
		}
		if verifier != nil {
			id, err := verifier.Verify(r.Context(), token)
			if err == nil && id.IsMachine() && machines[id.UserID] != "" {
				return machines[id.UserID], nil
			}
		}
		return "", crew.ErrUnauthenticated
	}, nil
}
