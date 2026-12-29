package sandbox

import (
	"errors"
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

// Resolve constructs the provider selected by an allowed Fleet model reference.
func Resolve(ref string) (keel.Model, error) {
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
	return model.New(p, keel.ModelInfo{Name: name}), nil
}
