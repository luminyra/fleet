package api_test

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luminyra/fleet/internal/cluster"
)

func TestScheduler(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"crew", "tide"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s, h := fixture(t, nil)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("GET", "/api/"+name, nil))
			if w.Code != 401 {
				t.Fatalf("unauthenticated status: %d", w.Code)
			}
			read := func() string {
				return call(
					t,
					h,
					"GET",
					name,
					"",
					200,
				)
			}
			if !strings.Contains(read(), `"enabled":false`) {
				t.Fatal("local mode reported remote scheduling")
			}
			token := strings.Repeat("A", 32)
			hub, err := cluster.New(map[string]string{"east": token})
			if err != nil {
				t.Fatal(err)
			}
			defer hub.Close()
			s.Scheduler = hub
			data := read()
			if !strings.Contains(data, `"enabled":true`) || strings.Contains(data, token) {
				t.Fatal("missing scheduler or exposed worker credentials")
			}
			call(
				t,
				h,
				"POST",
				name,
				"",
				405,
			)
		})
	}
}
