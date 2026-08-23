package retry

import (
	"testing"
	"time"
)

func TestBackoffDoublesAndCaps(t *testing.T) {
	base := time.Second
	if got := Backoff(base, 0, 0); got != time.Second {
		t.Fatalf("attempt 0: got %v want 1s", got)
	}
	if got := Backoff(base, 1, 0); got != 2*time.Second {
		t.Fatalf("attempt 1: got %v want 2s", got)
	}
	if got := Backoff(base, 2, 0); got != 4*time.Second {
		t.Fatalf("attempt 2: got %v want 4s", got)
	}
	// Cap at 3s.
	if got := Backoff(base, 5, int(3*time.Second)); got != 3*time.Second {
		t.Fatalf("capped: got %v want 3s", got)
	}
}

func TestNextRetryAt(t *testing.T) {
	now := time.Now()
	at := NextRetryAt(time.Second, 1, 0, now)
	if at.Sub(now) != 2*time.Second {
		t.Fatalf("next retry offset got %v want 2s", at.Sub(now))
	}
}
