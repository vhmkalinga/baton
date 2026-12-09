package baton

import (
	"math/rand/v2"
	"time"
)

// Backoff computes how long a failed job waits before its next attempt:
// Base doubled for every earlier attempt, capped at Max, with "equal jitter"
// (half fixed, half random) so jobs that failed together do not retry in
// lockstep.
type Backoff struct {
	Base time.Duration
	Max  time.Duration
}

// DefaultBackoff waits about 1s, 2s, 4s ... up to 10 minutes.
var DefaultBackoff = Backoff{Base: time.Second, Max: 10 * time.Minute}

// Delay returns the wait after the given attempt (1 for the first) failed.
func (b Backoff) Delay(attempt int) time.Duration {
	if b.Base <= 0 {
		b = DefaultBackoff
	}
	if b.Max < b.Base {
		b.Max = b.Base
	}
	d := b.Base
	for i := 1; i < attempt && d < b.Max; i++ {
		d *= 2
	}
	d = min(d, b.Max)
	return d/2 + rand.N(d/2+1)
}
