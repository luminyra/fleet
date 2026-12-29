package cluster

import (
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

// A gateway route needs a known upstream address. Keep the fixture on loopback.
func loadModelServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	if os.Getenv("FLEET_LOAD_GATEWAY_PORT") == "" {
		return httptest.NewServer(handler)
	}
	addr := loadSize(t, "FLEET_LOAD_UPSTREAM_PORT", 24084, 65535)
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: addr})
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewUnstartedServer(handler)
	s.Listener.Close()
	s.Listener = ln
	s.Start()
	return s
}

func loadModelEndpoint(t *testing.T, direct string) (string, string) {
	t.Helper()
	port := os.Getenv("FLEET_LOAD_GATEWAY_PORT")
	if port == "" {
		return direct, "local-fixture"
	}
	loadSize(t, "FLEET_LOAD_GATEWAY_PORT", 0, 65535)
	key := os.Getenv("FLEET_LOAD_GATEWAY_KEY")
	if key == "" {
		t.Fatal("missing FLEET_LOAD_GATEWAY_KEY")
	}
	return "http://127.0.0.1:" + port, key
}
