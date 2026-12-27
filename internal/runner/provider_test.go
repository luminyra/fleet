package runner

import (
	"slices"
	"testing"
)

func TestProviderEnv(t *testing.T) {
	for ref, want := range map[string][]string{
		"CLAUDE-test":        {"ANTHROPIC_API_KEY", "ANTHROPIC_BASE_URL"},
		"openai/claude-test": {"OPENAI_API_KEY", "OPENAI_BASE_URL"},
		"o3-mini":            {"OPENAI_API_KEY", "OPENAI_BASE_URL"},
		"gemini-flash":       {"GEMINI_API_KEY"},
		"deepseek-chat":      {"DEEPSEEK_API_KEY"},
		"kimi-k2":            {"MOONSHOT_API_KEY"},
		"ollama/gpt-test":    nil,
		"unsupported/gpt-5":  nil,
		"claude-fake/gpt-5":  nil,
		"openai/":            nil,
		"unknown":            nil,
	} {
		if got := providerEnv(ref); !slices.Equal(got, want) {
			t.Errorf("providerEnv(%q) = %q, want %q", ref, got, want)
		}
	}
}
