// Package slo implements error-budget burn-rate math and multi-window,
// multi-burn-rate alert evaluation (Google SRE Workbook, "Alerting on SLOs").
// Production paging runs in Prometheus rules (config/prometheus); this
// package mirrors the logic for Sentinel's own SLOs, tests and the dashboard.
package slo

import (
	"fmt"
	"time"
)

// Objective is an SLO target such as 0.999 over a window.
type Objective struct {
	Name   string
	Target float64
	Window time.Duration
}

// ErrorBudget is b = 1 - S.
func (o Objective) ErrorBudget() float64 { return 1 - o.Target }

// BurnRate is B = badRatio / b. A 1% bad ratio against 99.9% gives 10.
func (o Objective) BurnRate(badRatio float64) float64 {
	b := o.ErrorBudget()
	if b <= 0 {
		return 0
	}
	return badRatio / b
}

// Ratio is a bad/eligible count over a window; Eligible == 0 means no data.
type Ratio struct {
	Bad, Eligible float64
}

// Value returns bad/eligible and whether there was data.
func (r Ratio) Value() (float64, bool) {
	if r.Eligible <= 0 {
		return 0, false
	}
	return r.Bad / r.Eligible, true
}

// Severity of an alert decision.
type Severity string

const (
	SeverityNone   Severity = "none"
	SeverityTicket Severity = "ticket"
	SeverityPage   Severity = "page"
	// SeverityNoData is reported explicitly rather than treated as healthy.
	SeverityNoData Severity = "no_data"
)

// Rule fires when both the long and short window burn above Threshold.
type Rule struct {
	Long, Short time.Duration
	Threshold   float64
	Severity    Severity
}

// DefaultRules are the design's starting points for a 30-day SLO.
var DefaultRules = []Rule{
	{Long: time.Hour, Short: 5 * time.Minute, Threshold: 14.4, Severity: SeverityPage},
	{Long: 6 * time.Hour, Short: 30 * time.Minute, Threshold: 6, Severity: SeverityPage},
	{Long: 72 * time.Hour, Short: 6 * time.Hour, Threshold: 1, Severity: SeverityTicket},
}

// Decision is the outcome of evaluating rules.
type Decision struct {
	Severity Severity
	Rule     *Rule
	Reason   string
}

// Evaluate checks rules in order (pages first). windows maps window length
// to its observed ratio. Missing or empty long windows yield SeverityNoData
// unless another rule fires.
func Evaluate(o Objective, rules []Rule, windows map[time.Duration]Ratio) Decision {
	noData := false
	for i := range rules {
		r := &rules[i]
		long, okL := windows[r.Long].Value()
		short, okS := windows[r.Short].Value()
		if !okL || !okS {
			noData = true
			continue
		}
		bl, bs := o.BurnRate(long), o.BurnRate(short)
		if bl > r.Threshold && bs > r.Threshold {
			return Decision{Severity: r.Severity, Rule: r,
				Reason: fmt.Sprintf("%s burn %.1fx (%s) and %.1fx (%s) > %.1f", o.Name, bl, r.Long, bs, r.Short, r.Threshold)}
		}
	}
	if noData {
		return Decision{Severity: SeverityNoData, Reason: "insufficient traffic or missing data"}
	}
	return Decision{Severity: SeverityNone}
}
