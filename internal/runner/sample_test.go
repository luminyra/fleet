package runner

import (
	"testing"
	"time"
)

func TestAggregate(t *testing.T) {
	t.Parallel()
	now := time.Now()
	rows := aggregate(" 10 1 1.2 100\n11 10 2.8 20\n12 11 4.0 10\n13 1 98.5 111\ninvalid row\n", now)
	if s := rows[10]; s.At != now || s.Processes != 3 || s.RSS != 130*1024 || s.CPU != 8 {
		t.Fatal(s)
	}
}
