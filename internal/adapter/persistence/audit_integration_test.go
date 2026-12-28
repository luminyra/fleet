//go:build integration

package persistence

import (
	"os"
	"testing"

	"github.com/luminyra/cask/casktest"
)

func TestAuditQueryPostgres(t *testing.T) {
	if os.Getenv("FLEET_TEST_DATABASE_URL") == "" {
		t.Skip("set FLEET_TEST_DATABASE_URL to a disposable PostgreSQL database")
	}
	testAuditQuery(t, casktest.Open(t, "FLEET_TEST_DATABASE_URL", nil), "postgres")
}
