package data

import (
	"testing"
	"time"
)

func TestRetryBackoffIncreasesAndCaps(t *testing.T) {
	first := retryBackoff(1)
	second := retryBackoff(2)
	later := retryBackoff(20)
	if first <= 0 {
		t.Fatalf("first backoff = %s", first)
	}
	if second <= first {
		t.Fatalf("second backoff = %s, want greater than %s", second, first)
	}
	if later > 64*time.Second {
		t.Fatalf("later backoff = %s, want capped at 64s", later)
	}
}
