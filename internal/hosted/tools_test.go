package hosted

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/luminyra/keel"
	"github.com/luminyra/keel/keeltest"
)

func TestLocalToolScope(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "workspace")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"doc", "../outside", ".env", "client.key", "credentials.json"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("content:"+name), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("../outside", filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	local, err := Tools(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(local) != 3 || local[0].Spec().Name != "Read" || local[1].Spec().Name != "Glob" || local[2].Spec().Name != "Grep" {
		t.Fatalf("unexpected tools %v", local)
	}
	for _, name := range []string{"mcp__berth__demo__hello", "mcp__project__exec"} {
		local = append(local, keel.Func(keel.ToolSpec{Name: name, Schema: []byte(`{"type":"object"}`)}, func(context.Context, *keel.Call, struct{}) (keel.Result, error) { return keel.Text("called"), nil }))
	}
	for _, tc := range []struct{ name, args, want string }{
		{"Read", `{"file_path":"doc"}`, "content:doc"},
		{"Read", `{"file_path":"../outside"}`, ""},
		{"Read", `{"file_path":"link"}`, ""},
		{"Read", `{"file_path":"client.key"}`, ""},
		{"Read", `{"file_path":".env"}`, ""},
		{"Read", `{"file_path":"credentials.json"}`, ""},
		{"Grep", `{"pattern":"content","output_mode":"content"}`, "content:doc"},
		{"mcp__berth__demo__hello", "{}", "called"},
		{"mcp__project__exec", "{}", ""},
	} {
		t.Run(tc.name+" "+tc.args, func(t *testing.T) {
			var reply keeltest.Reply
			reply.Calls = append(reply.Calls, keeltest.Call(tc.name, tc.args))
			model := keeltest.New(reply, keeltest.Reply{Text: "done"})
			agent := keel.Agent{Dir: dir, Tools: local, Model: model, Policy: Policy()}
			session, err := agent.Open(t.Context(), "local")
			if err != nil {
				t.Fatal(err)
			}
			run, err := session.Submit(t.Context(), keel.Input{Text: "test"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := run.Wait(t.Context()); err != nil {
				t.Fatal(err)
			}
			requests := model.Requests()
			if len(requests) != 2 {
				t.Fatalf("%d model requests", len(requests))
			}
			msgs := requests[1].Messages
			result := msgs[len(msgs)-1].Parts[0].ToolResult
			if result == nil || result.IsError != (tc.want == "") {
				t.Fatalf("unexpected tool outcome: %+v", result)
			}
			seen := ""
			for _, part := range result.Content {
				seen += part.Text
			}
			if (tc.want != "" && !strings.Contains(seen, tc.want)) || (tc.want == "" && (strings.Contains(seen, "called") || strings.Contains(seen, "content:"))) {
				t.Fatal(seen)
			}
			for _, forbidden := range []string{"content:../outside", "content:.env", "content:client.key", "content:credentials.json"} {
				if strings.Contains(seen, forbidden) {
					t.Fatal(seen)
				}
			}
		})
	}
}
