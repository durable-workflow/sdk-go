package dwlaravel

import (
	"testing"
	"time"
)

func TestPollTimeoutKeepsZeroAsAnImmediatePoll(t *testing.T) {
	for seconds, want := range map[int]time.Duration{0: -1, 1: time.Second, 5: 5 * time.Second, 60: time.Minute} {
		if got := pollTimeout(seconds); got != want {
			t.Errorf("pollTimeout(%d) = %v, want %v", seconds, got, want)
		}
	}
}
