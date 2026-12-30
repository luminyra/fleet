package identity

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	ward "github.com/luminyra/ward/sdk/go"
)

func TestCreateAgentWardResponses(t *testing.T) {
	const owner = "10101010-1111-4111-8111-111111111111"
	const id = ward.MachinePrefix + "aaaaaaaa-2222-4222-8222-222222222222"
	const machine = `{"machineId":"` + id + `","kind":"agent","ownerUserId":"` + owner + `","future":true}`
	const enrollment = `{"code":"enroll_test"}`
	const invalid = "create Ward machine: invalid Ward response"
	const retry = "machine " + id + " was created; issue a new enrollment code in Ward"
	atLimit := machine + strings.Repeat(" ", (64<<10)-len(machine))
	for _, tc := range []struct {
		name                     string
		status                   int
		body, length, code, want string
	}{
		{"at limit", 200, atLimit, "", enrollment, ""},
		{"over limit", 200, atLimit + " ", "", enrollment, invalid},
		{"second value", 200, machine + enrollment, "", enrollment, invalid},
		{"short read", 200, machine, "65536", enrollment, invalid},
		{"null machine", 200, "null", "", enrollment, "unexpected Ward machine identity"},
		{"unauthorized", 401, enrollment, "", enrollment, "create Ward machine: Ward returned HTTP 401"},
		{"null code", 200, machine, "", "null", retry},
		{"second code", 200, machine, "", enrollment + enrollment, retry},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/machines":
					if tc.length != "" {
						w.Header().Set("Content-Length", tc.length)
					}
					w.WriteHeader(tc.status)
					_, _ = io.WriteString(w, tc.body)
				case "/v1/machines/" + id + ":createEnrollmentCode":
					_, _ = io.WriteString(w, tc.code)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer srv.Close()
			code, got, err := createAgent(t.Context(), srv.Client(), srv.URL, "test", owner, "agent")
			if tc.want != "" {
				if err == nil || err.Error() != tc.want || code != "" || got != "" {
					t.Fatalf("expected no credentials and error %q, got %v", tc.want, err)
				}
			} else if err != nil || code != "enroll_test" || got != id {
				t.Fatalf("expected a valid enrollment, got %v", err)
			}
		})
	}
}
