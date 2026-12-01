package worker

import (
	"math"
	"testing"
	"time"
)

func TestBackoffBoundsAndCap(t *testing.T) {
	p := RetryPolicy{Base: time.Second, Max: 8 * time.Second}
	for _, tc := range []struct {
		attempt int32
		cap     time.Duration
	}{{1, time.Second}, {2, 2 * time.Second}, {3, 4 * time.Second}, {4, 8 * time.Second}, {5, 8 * time.Second}, {math.MaxInt32, 8 * time.Second}} {
		for i := 0; i < 100; i++ {
			got := p.Delay(tc.attempt)
			if got < tc.cap/2 || got > tc.cap {
				t.Fatalf("attempt=%d delay=%s", tc.attempt, got)
			}
		}
	}
	p = RetryPolicy{Base: time.Duration(math.MaxInt64/2 + 1), Max: time.Duration(math.MaxInt64)}
	if delay := p.Delay(math.MaxInt32); delay < 0 || delay < p.Max/2 {
		t.Fatalf("overflow: %s", delay)
	}
}
