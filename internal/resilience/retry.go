package resilience

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

// Permanent marks an error that must not be retried (e.g. validation).
type Permanent struct{ Err error }

func (p Permanent) Error() string { return p.Err.Error() }
func (p Permanent) Unwrap() error { return p.Err }

// Policy configures jittered exponential backoff.
type Policy struct {
	Attempts int
	Base     time.Duration
	Max      time.Duration
}

// Backoff returns a full-jitter delay for attempt n (0-based).
func (p Policy) Backoff(n int) time.Duration {
	d := p.Base << min(n, 30)
	if d <= 0 || d > p.Max {
		d = p.Max
	}
	return time.Duration(rand.Int64N(int64(d) + 1))
}

// Retry runs fn until it succeeds, returns a Permanent error, attempts are
// exhausted or ctx is done. The last error is returned.
func Retry(ctx context.Context, p Policy, fn func(context.Context) error) error {
	var err error
	for n := 0; n < max(1, p.Attempts); n++ {
		if err = fn(ctx); err == nil {
			return nil
		}
		var perm Permanent
		if errors.As(err, &perm) {
			return perm.Err
		}
		if n == p.Attempts-1 {
			break
		}
		t := time.NewTimer(p.Backoff(n))
		select {
		case <-ctx.Done():
			t.Stop()
			return errors.Join(err, ctx.Err())
		case <-t.C:
		}
	}
	return err
}
