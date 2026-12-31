package telemetry

import (
	"errors"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)

func span(id, svc, caller string, at time.Time, ms float64, failed bool) Event {
	return Event{ID: id, Scope: "shop", Service: svc, Caller: caller, Kind: KindSpan,
		EventTime: at, SchemaVersion: SchemaVersion, DurationMs: ms, Error: failed}
}

func TestObserveDedupAndLateness(t *testing.T) {
	a := NewAggregator("shop", 100)
	if o, err := a.Observe(span("a", "api", "", t0.Add(time.Minute), 10, false)); err != nil || o != Accepted {
		t.Fatalf("first: %v %v", o, err)
	}
	if o, _ := a.Observe(span("a", "api", "", t0.Add(time.Minute), 10, false)); o != Duplicate {
		t.Fatalf("duplicate not detected: %v", o)
	}
	if o, _ := a.Observe(span("b", "api", "", t0.Add(time.Minute-5*time.Second), 10, false)); o != Accepted {
		t.Fatalf("event within lateness rejected: %v", o)
	}
	if o, _ := a.Observe(span("c", "api", "", t0, 10, false)); o != Late {
		t.Fatalf("late event accepted: %v", o)
	}
	// Another service's progress does not make this one's events late.
	if o, _ := a.Observe(span("d", "db", "", t0, 10, false)); o != Accepted {
		t.Fatalf("independent service event rejected: %v", o)
	}
	if wm := a.Watermark(); !wm.Equal(t0.Add(-Lateness)) {
		t.Fatalf("watermark = %v, want slowest active service minus lateness", wm)
	}
	if _, err := a.Observe(Event{ID: "x", Scope: "other", Service: "s", Kind: KindSpan, EventTime: t0, SchemaVersion: 1}); !errors.Is(err, ErrScopeMismatch) {
		t.Fatalf("scope mismatch: %v", err)
	}
	st := a.Stats()
	if st.Accepted != 3 || st.Duplicate != 1 || st.Late != 1 || st.Invalid != 1 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestValidateRejectsBadEvents(t *testing.T) {
	bad := []Event{
		{},
		span("", "api", "", t0, 1, false),
		span("a", "api", "api", t0, 1, false),
		{ID: "a", Scope: "shop", Service: "api", Kind: KindMetric, EventTime: t0, SchemaVersion: 1},
		{ID: "a", Scope: "shop", Service: "api", Kind: KindSpan, EventTime: t0, SchemaVersion: 2},
	}
	for i, e := range bad {
		if err := e.Validate(); !errors.Is(err, ErrInvalid) {
			t.Errorf("case %d: want ErrInvalid, got %v", i, err)
		}
	}
}

func TestWindowsMaskMissingData(t *testing.T) {
	a := NewAggregator("shop", 100)
	// Two requests in one bucket, 20 s before the cutoff.
	at := t0.Add(-20 * time.Second)
	a.Observe(span("1", "api", "web", at, 10, false))
	a.Observe(span("2", "api", "web", at.Add(time.Second), 30, true))
	ws := a.Windows(t0)
	if len(ws) != 2 || ws[0].Service != "api" || ws[1].Service != "web" {
		t.Fatalf("services = %+v", ws)
	}
	api := ws[0]
	slot := WindowSlots - 4 // bucket [t0-20s, t0-15s)
	if !api.Mask[slot][fRequestRate] || api.Values[slot][fErrorRate] != 0.5 || api.Values[slot][fLatencyMean] != 20 {
		t.Fatalf("bucket features wrong: %v %v", api.Values[slot][:5], api.Mask[slot][:5])
	}
	if api.Mask[slot-1][fRequestRate] || api.Mask[slot][FeatureIndex("cpu_util")] {
		t.Fatal("missing data must be masked")
	}
	for _, m := range ws[1].Mask {
		if m[fRequestRate] {
			t.Fatal("caller without own spans must be masked")
		}
	}
	edges := a.Edges(t0)
	if len(edges) != 1 || edges[0].Caller != "web" || edges[0].Callee != "api" || edges[0].Values[8] != 2 {
		t.Fatalf("edges = %+v", edges)
	}
	if got := a.Edges(t0.Add(EdgeTTL + time.Minute)); len(got) != 0 {
		t.Fatalf("stale edge kept: %+v", got)
	}
}
