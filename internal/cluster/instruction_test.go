package cluster

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luminyra/crew"
	"github.com/luminyra/trans"
)

func TestExchangeSingleInstruction(t *testing.T) {
	exchangeBody := func(body string) (instruction, error) {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, body)
		}))
		defer s.Close()
		w := &crew.Worker{URL: s.URL, Header: make(http.Header)}
		return exchange(t.Context(), w, s.Client(), report{})
	}

	const prompt = `{"Op":"prompt","Text":"test","future":true}`
	for _, tc := range []struct {
		body string
		want instruction
		err  error
	}{
		{"{}", instruction{}, nil},
		{prompt + " \r\n", instruction{"prompt", "test"}, nil},
		{"null", instruction{}, errLost},
		{"", instruction{}, io.EOF},
		{prompt + ` {"Op":"stop"}`, instruction{}, trans.ErrTrailingJSON},
		{prompt + "!", instruction{}, trans.ErrTrailingJSON},
	} {
		if got, err := exchangeBody(tc.body); got != tc.want || !errors.Is(err, tc.err) {
			t.Errorf("body %q returned %+v, %v", tc.body, got, err)
		}
	}

	want := instruction{"prompt", strings.Repeat("<", (64<<10)-len(`{"text":""}`))}
	body, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := exchangeBody(string(body)); err != nil || got != want {
		t.Fatalf("escaped prompt: received %d bytes, %v", len(got.Text), err)
	}
	got, err := exchangeBody(prompt + strings.Repeat(" ", maxInstructionBytes+1-len(prompt)))
	if e, ok := errors.AsType[*http.MaxBytesError](err); !ok || e.Limit != maxInstructionBytes || got != (instruction{}) {
		t.Fatalf("oversized instruction: %+v, %v", got, err)
	}
}
