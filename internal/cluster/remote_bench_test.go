package cluster

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/trans"
)

func BenchmarkDecodeBody(b *testing.B) {
	for _, n := range []int{0, 16} {
		b.Run(fmt.Sprintf("events=%d", n), func(b *testing.B) {
			req := report{ID: "agent-002342", Delivery: 48, PID: 48621, LongPoll: true}
			for range n {
				req.Events = append(req.Events, core.Event{Type: "stdout", Text: strings.Repeat("message", 32)})
			}
			body, err := json.Marshal(req)
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			for b.Loop() {
				var out report
				if err := (trans.JSONBody{MaxBytes: 2 << 20}).Decode(bytes.NewReader(body), &out); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
