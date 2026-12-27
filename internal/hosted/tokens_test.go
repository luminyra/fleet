package hosted

import (
	"context"
	"errors"
	"sync"
	"testing"
)

type transient struct{ failed bool }

func (s *transient) Token(context.Context) (string, error) {
	if !s.failed {
		s.failed = true
		return "discard", errors.New("sensitive Ward response")
	}
	return "renewed", nil
}

func TestBrokerFailureAndRecovery(t *testing.T) {
	parent, child, err := SocketPair()
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	src, err := newSource(child)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	go ServeTokens(t.Context(), parent, new(transient))
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := src.Token(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation lost: %v", err)
	}
	if token, err := src.Token(t.Context()); token != "" || err != errToken {
		t.Fatal("leaked token or Ward error")
	}
	var requests sync.WaitGroup
	for range 8 {
		requests.Go(func() {
			if token, err := src.Token(t.Context()); err != nil || token != "renewed" {
				t.Errorf("renewal failed: %v", err)
			}
		})
	}
	requests.Wait()
	if err := parent.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Token(t.Context()); err != errToken {
		t.Fatal("token available after broker shutdown")
	}
}
