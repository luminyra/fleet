package runner

import "testing"

func TestDecode(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ name, frame, kind string }{
		{"approval pending", `{"type":"event","event":{"type":"approval.pending","text":"demo · ticket","result":{"text":"private"}}}`, "approval.pending"},
		{"approval done", `{"type":"event","event":{"type":"approval.done","text":"demo · ticket"}}`, "approval.done"},
		{"cancel conflict", `{"type":"event","event":{"type":"approval.cancel_conflict","text":"demo · ticket"}}`, "approval.cancel_conflict"},
		{"cancel failure", `{"type":"event","event":{"type":"approval.cancel_failed","text":"demo · ticket","error":"private"}}`, "approval.cancel_failed"},
		{"ignore delta", `{"type":"event","event":{"type":"text.delta","text":"hello"}}`, ""},
		{"reject prompt", `{"type":"response","id":"prompt","ok":false,"error":"private"}`, "run.failed"},
		{"failure", `{"type":"event","event":{"type":"run.completed","outcome":{"status":"failed","error":"private"}}}`, "run.failed"},
		{"success", `{"type":"event","event":{"type":"run.completed","usage":{"Input":1,"CacheRead":1,"CacheWrite1h":1,"Output":4},"outcome":{"status":"done"}}}`, "run.completed"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e, err := decode([]byte(tt.frame))
			if err != nil || e.Type != tt.kind || e.Text == "private" {
				t.Fatal(e, err)
			}
			if tt.kind == "run.completed" && (e.Input != 3 || e.Output != 4) {
				t.Fatal(e)
			}
		})
	}
}
