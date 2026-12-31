package slo

import (
	"math"
	"testing"
	"time"
)

func TestBurnRate(t *testing.T) {
	o := Objective{Name: "checkout", Target: 0.999, Window: 30 * 24 * time.Hour}
	if got := o.BurnRate(0.01); math.Abs(got-10) > 1e-9 {
		t.Fatalf("burn = %v, want 10", got)
	}
}

func TestEvaluate(t *testing.T) {
	o := Objective{Name: "checkout", Target: 0.999}
	w := func(long, short float64) map[time.Duration]Ratio {
		m := map[time.Duration]Ratio{}
		for _, r := range DefaultRules {
			m[r.Long] = Ratio{Bad: 0, Eligible: 1000}
			m[r.Short] = Ratio{Bad: 0, Eligible: 1000}
		}
		m[time.Hour] = Ratio{Bad: long * 1000, Eligible: 1000}
		m[5*time.Minute] = Ratio{Bad: short * 1000, Eligible: 1000}
		return m
	}
	if d := Evaluate(o, DefaultRules, w(0.02, 0.02)); d.Severity != SeverityPage {
		t.Fatalf("fast burn: %+v", d)
	}
	// Long window burning but short window recovered: no page (reset quickly).
	if d := Evaluate(o, DefaultRules, w(0.02, 0.0)); d.Severity != SeverityNone {
		t.Fatalf("recovered: %+v", d)
	}
	if d := Evaluate(o, DefaultRules, map[time.Duration]Ratio{}); d.Severity != SeverityNoData {
		t.Fatalf("no data: %+v", d)
	}
}
