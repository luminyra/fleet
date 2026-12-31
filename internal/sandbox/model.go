package sandbox

import (
	"errors"
	"net/http"
	"os"
	"strings"

	"github.com/luminyra/keel"
	"github.com/luminyra/keel/model"
)

// Provider resolves Fleet's optional provider prefix. An unknown explicit
// provider must never inherit credentials inferred from the model name.
func Provider(ref string) (model.Builtin, string) {
	if key, name, explicit := strings.Cut(ref, "/"); explicit {
		p, _ := model.LookupBuiltin(strings.ToLower(key))
		return p, name
	}
	return model.GuessBuiltin(ref), ref
}

// UserEnv names the end user of a one-shot job to its child process.
const UserEnv = "FLEET_JOB_USER"

// userHeader tells the gateway, Weir, which end user a request is for.
const userHeader = "X-Weir-End-User"

// resourceHeader names what the request is for. Weir's budget for each end
// user holds only for requests that name both. All jobs share one resource:
// one per job would give every job a new allowance.
const (
	resourceHeader = "X-Weir-Resource"
	jobResource    = "sandbox"
)

// Resolve constructs the provider selected by an allowed Fleet model reference.
func Resolve(ref string) (keel.Model, error) { return resolve(ref, "") }

// resolve names user, unless empty, on every request to the gateway that the
// operator configured. A provider without one gets no request at all, since
// the usage would go uncounted and the ID to a vendor.
func resolve(ref, user string) (keel.Model, error) {
	builtin, name := Provider(ref)
	if name == "" {
		return nil, errors.New("missing sandbox model")
	}
	dialect, ok := model.Dialects[builtin.Dialect]
	if !ok {
		return nil, errors.New("unknown sandbox model provider")
	}
	p := &model.Provider{Dialect: dialect, BaseURL: builtin.BaseURL}
	if builtin.APIKeyEnv != "" {
		p.APIKey = os.Getenv(builtin.APIKeyEnv)
		if p.APIKey == "" {
			return nil, errors.New("missing sandbox model credentials")
		}
	}
	if builtin.BaseURLEnv != "" {
		p.BaseURL = os.Getenv(builtin.BaseURLEnv)
	}
	if user != "" {
		if builtin.BaseURLEnv == "" || p.BaseURL == "" {
			return nil, errors.New("a job for a user needs a model gateway")
		}
		p.Header = http.Header{userHeader: {user}, resourceHeader: {jobResource}}
		// Go repeats custom headers on a redirect to another host.
		p.Client = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	return model.New(p, keel.ModelInfo{Name: name}), nil
}
