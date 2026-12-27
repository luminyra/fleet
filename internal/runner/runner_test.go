package runner

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/fleet/internal/core"
)

func TestRPC(t *testing.T) {
	t.Setenv("FLEET_TOKEN", "never pass me")
	t.Setenv("OPENAI_API_KEY", "other-provider")
	t.Setenv("ANTHROPIC_API_KEY", "key-not-for-events")
	dir := t.TempDir()
	binary := filepath.Join(dir, "test-keel")
	script := `#!/bin/sh
set -eu
[ -z "${FLEET_TOKEN-}${OPENAI_API_KEY-}" ]
[ "$HOME" -ef "$PWD/test-agent" ]
case "$*" in *"--mode dontAsk --sandbox read-only --no-mcp"*) ;; *) exit 2;; esac
echo '{"type":"ready","ok":true,"data":{"session":"test-session"}}'
while IFS= read -r cmd; do
 case "$cmd" in
  *'"type":"prompt"'*)
    echo '{"type":"event","event":{"type":"message.completed","message":{"parts":[{"type":"thinking","text":"private"},{"type":"text","text":"key-not-for-events"}]}}}';;
  *'"type":"abort"'*)
    echo '{"type":"event","event":{"type":"run.completed","outcome":{"status":"aborted"}}}';;
  *) exit 2;;
 esac
done
`
	if err := os.WriteFile(binary, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	events := make(chan core.Event, 8)
	p, err := New(binary, dir)("test-agent", core.Config{Workspace: dir, Model: "claude-test"}, func(e core.Event) { events <- e })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Stop() })
	receive := func(kind string) core.Event {
		t.Helper()
		select {
		case e := <-events:
			if e.Type != kind {
				t.Fatalf("want %q, got %+v", kind, e)
			}
			return e
		case <-time.After(4 * time.Second):
			t.Fatal("timeout waiting for " + kind)
		}
		return core.Event{}
	}
	if e := receive("ready"); e.Session != "test-session" {
		t.Fatal(e)
	}
	if s, err := p.Sample(); err != nil || s.Processes < 1 || s.RSS <= 0 {
		t.Fatal(s, err)
	}
	if err := p.Prompt("hello\nworld"); err != nil {
		t.Fatal(err)
	}
	if e := receive("assistant.message"); e.Text != "[redacted]" {
		t.Fatal(e)
	}
	if err := p.Abort(); err != nil {
		t.Fatal(err)
	}
	receive("run.aborted")
	if err := p.Stop(); err != nil {
		t.Fatal(err)
	}
	if err := p.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := p.Prompt("after exit"); err == nil {
		t.Fatal("accepted prompt after exit")
	}
}

func TestStopIgnoresEOF(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	binary := filepath.Join(dir, "hang")
	if err := os.WriteFile(binary, []byte(`#!/bin/sh
echo '{"type":"ready","ok":true,"data":{"session":"test"}}'
sleep 30 &
wait
`), 0700); err != nil {
		t.Fatal(err)
	}
	events := make(chan core.Event, 4)
	p, err := New(binary, dir)("hang-agent", core.Config{Workspace: dir}, func(e core.Event) { events <- e })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Stop() })
	select {
	case <-events:
	case <-time.After(5 * time.Second):
		t.Fatal("no ready event")
	}
	done := make(chan error, 1)
	go func() { done <- p.Wait() }()
	if err := p.Stop(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected forced shutdown")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("process group did not shut down")
	}
}

func TestEventSecrets(t *testing.T) {
	text := redactEvent(strings.NewReplacer("known-test-value", "[redacted]"), "known-test-value user@example.com https://user:pass123@db.local/log")
	if strings.Contains(text, "known-test-value") || strings.Contains(text, "pass123") || !strings.Contains(text, "user@example.com") {
		t.Fatal("credential masking changed unrelated content or missed a secret")
	}
}
