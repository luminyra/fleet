package api_test

import (
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"testing"

	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/manager"
)

func TestPagedCatalog(t *testing.T) {
	t.Parallel()
	s, h := fixture(t, nil)
	for i := 0; i < 25; i++ {
		_, err := s.Manager.Create(core.Config{Name: fmt.Sprintf("Agent %02d", i), Model: "Shared", Workspace: "/work"})
		if err != nil {
			t.Fatal(err)
		}
	}
	get := func(params string) manager.AgentPage {
		t.Helper()
		var p manager.AgentPage
		if err := json.Unmarshal([]byte(call(t, h, "GET", "agents?"+params, "", 200)), &p); err != nil {
			t.Fatal(err)
		}
		return p
	}
	a, b := get("limit=20"), get("offset=20&limit=20")
	if p := get("status=stopped&q=Agent+24"); p.Status != "stopped" || p.Total != 1 || p.Summary.Total != 25 {
		t.Fatal(p)
	}
	if p := get("status=failed"); p.Status != "failed" || p.Total != 0 || p.Summary.Total != 25 {
		t.Fatal(p)
	}
	call(t, h, "GET", "agents?status=invalid", "", 400)
	if a.Total != 25 || b.Total != 25 || len(a.Items) != 20 || len(b.Items) != 5 || b.Items[4].Name != "Agent 24" {
		t.Fatal(a, b)
	}
	for _, q := range []string{"Agent 24", b.Items[4].ID} {
		p := get("q=" + url.QueryEscape(q))
		if p.Total != 1 || len(p.Items) != 1 || p.Items[0].ID != b.Items[4].ID || p.Summary.Total != 25 {
			t.Fatal(q, p)
		}
	}
	for _, q := range []string{" SHARED ", "本机", "已停止", "/work"} {
		p := get("q=" + url.QueryEscape(q) + "&limit=2&offset=1")
		if p.Total != 25 || len(p.Items) != 2 || p.Items[0].ID != a.Items[1].ID {
			t.Fatal(q, p)
		}
	}
	for _, params := range []string{"q=absent", "offset=9223372036854775807&limit=100"} {
		p := get(params)
		if p.Items == nil || len(p.Items) != 0 || p.Summary.Total != 25 {
			t.Fatal(params, p)
		}
	}
	for _, params := range []string{"limit=0", "limit=101", "limit=x", "offset=-1", "offset=x"} {
		call(t, h, "GET", "agents?"+params, "", 400)
	}
	var all []core.Agent
	if err := json.Unmarshal([]byte(call(t, h, "GET", "agents", "", 200)), &all); err != nil {
		t.Fatal(err)
	}
	if !slices.EqualFunc(all, append(a.Items, b.Items...), func(a, b core.Agent) bool { return a.ID == b.ID }) {
		t.Fatal("page order differs from legacy catalog")
	}
}
