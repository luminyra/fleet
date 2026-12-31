package sandbox

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/loom"
)

// A gateway that redirects must not pass the user or the key on.
func TestUserStaysWithGateway(t *testing.T) {
	var elsewhere, asked atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere.Add(1) }))
	defer other.Close()
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		if got := r.Header.Values("X-Weir-End-User"); len(got) != 1 || got[0] != "usr_1" || r.Header.Get("X-Weir-Resource") != "sandbox" || r.Header.Get("X-Api-Key") != "model-key" || r.URL.Path != "/v1/messages" {
			t.Errorf("unexpected request %s for %q", r.URL.Path, got)
		}
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	}))
	defer gateway.Close()
	t.Setenv("ANTHROPIC_API_KEY", "model-key")
	t.Setenv("ANTHROPIC_BASE_URL", gateway.URL)
	m, err := resolve("anthropic/deepseek-flash", "usr_1")
	if err != nil {
		t.Fatal(err)
	}
	req := &loom.Request{Model: "deepseek-flash", MaxTokens: 1, Messages: []loom.Message{{Role: loom.RoleUser, Parts: []loom.Part{loom.Text("hi")}}}}
	// Keel repeats a refused request with growing pauses. Two are enough.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err = m.Stream(ctx, req, func(loom.Event) error { return nil })
	if err == nil || strings.Contains(err.Error(), "model-key") || strings.Contains(err.Error(), "usr_1") || asked.Load() == 0 || elsewhere.Load() != 0 {
		t.Fatalf("redirect: %v, %d requests to the gateway, %d elsewhere", err, asked.Load(), elsewhere.Load())
	}
}

func TestUserNeedsGateway(t *testing.T) {
	t.Setenv("ANTHROPIC_API_KEY", "model-key")
	t.Setenv("ANTHROPIC_BASE_URL", "")
	t.Setenv("DEEPSEEK_API_KEY", "model-key")
	for _, ref := range []string{"anthropic/test", "deepseek/deepseek-chat"} {
		if _, err := resolve(ref, "usr_1"); err == nil {
			t.Errorf("%s would name a user to a vendor", ref)
		}
		if _, err := resolve(ref, ""); err != nil {
			t.Errorf("%s without a user: %v", ref, err)
		}
	}
}
