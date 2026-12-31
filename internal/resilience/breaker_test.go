package resilience

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestBreaker(t *testing.T) {
	now := time.Unix(0, 0)
	b := NewBreaker(2, time.Second)
	b.Now = func() time.Time { return now }
	b.Record(false)
	if !b.Allow() {
		t.Fatal("opened too early")
	}
	b.Record(false)
	if b.Allow() {
		t.Fatal("should be open")
	}
	now = now.Add(2 * time.Second)
	if !b.Allow() || b.Allow() {
		t.Fatal("half-open must admit exactly one probe")
	}
	b.Record(true)
	if !b.Allow() {
		t.Fatal("should close after successful probe")
	}
}

func TestRetryStopsOnPermanent(t *testing.T) {
	calls := 0
	err := Retry(context.Background(), Policy{Attempts: 5, Base: time.Microsecond, Max: time.Millisecond},
		func(context.Context) error { calls++; return Permanent{errors.New("bad input")} })
	if calls != 1 || err == nil {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
	calls = 0
	_ = Retry(context.Background(), Policy{Attempts: 3, Base: time.Microsecond, Max: time.Millisecond},
		func(context.Context) error { calls++; return errors.New("transient") })
	if calls != 3 {
		t.Fatalf("calls=%d, want 3", calls)
	}
}
