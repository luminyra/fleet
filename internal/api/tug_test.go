package api_test

import (
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestTug(t *testing.T) {
	t.Parallel()
	s, h := fixture(t, nil)
	read := func(status int) string {
		t.Helper()
		return call(
			t, h, "GET", "tug", "", status,
		)
	}
	read(404)
	s.TugSnapshot = filepath.Join(t.TempDir(), "services.json")
	h = s.Handler()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/tug", nil))
	if w.Code != 401 {
		t.Fatalf("unauthenticated request returned %d", w.Code)
	}
	call(
		t, h, "POST", "tug", "", 405,
	)
	read(503)
	const valid = `{"observedAt":"2026-12-27T10:00:00Z","services":[` +
		`{"name":"bell","pid":32,"address":"https://example.com","after":["ward"]}]}`
	for _, tc := range []struct {
		name, input string
		status      int
	}{
		{name: "snapshot", input: valid, status: 200},
		{name: "credential", input: strings.Replace(valid, "https://", "https://secret@", 1), status: 503},
		{name: "query", input: strings.Replace(valid, ".com", ".com?key=secret", 1), status: 503},
		{name: "configuration", input: `{"token":"secret"}`, status: 503},
		{name: "missing list", input: `{"observedAt":"2026-12-27T10:00:00Z"}`, status: 503},
		{name: "too large", input: valid + strings.Repeat(" ", 1<<20), status: 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(s.TugSnapshot, []byte(tc.input), 0600); err != nil {
				t.Fatal(err)
			}
			body := read(tc.status)
			if strings.Contains(body, "secret") || strings.Contains(body, s.TugSnapshot) {
				t.Fatal("leaked snapshot metadata")
			}
			if tc.status == 200 && !strings.Contains(body, `"after":["ward"]`) {
				t.Fatal("missing dependency")
			}
		})
	}
}
