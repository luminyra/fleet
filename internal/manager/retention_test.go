package manager

import (
	"strings"
	"testing"

	"github.com/luminyra/fleet/internal/core"
)

func TestEventTextRetention(t *testing.T) {
	var a entry
	for i := range 8 {
		a.record(core.Event{Text: strings.Repeat(string(rune('a'+i)), 16<<10)})
	}
	if len(a.Events) != 4 || a.Events[0].Text[0] != 'e' {
		t.Fatal("expected latest 64 KiB")
	}
}
