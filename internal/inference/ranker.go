// Package inference defines the root-cause ranking contract and a composite
// ranker that calls the model under a deadline and degrades to a
// deterministic fallback on timeout, overload or failure.
package inference

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/graph"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/resilience"
)

// Status is the terminal outcome of a ranking.
type Status string

const (
	StatusRanked    Status = "RANKED"    // calibrated model ranking
	StatusFallback  Status = "FALLBACK"  // deterministic heuristic ranking
	StatusAbstained Status = "ABSTAINED" // insufficient evidence or confidence
)

// ErrUnavailable means a ranker cannot currently serve requests.
var ErrUnavailable = errors.New("ranker unavailable")

// Candidate is one probable origin.
type Candidate struct {
	Service string  `json:"service"`
	Score   float64 `json:"score"`
	// Probability is set only by calibrated rankers. Heuristic scores are
	// not probabilities.
	Probability *float64 `json:"probability,omitempty"`
	Evidence    []string `json:"evidence,omitempty"`
}

// Result is a ranking of one snapshot.
type Result struct {
	SnapshotID   string      `json:"snapshot_id"`
	Method       string      `json:"method"`
	ModelVersion string      `json:"model_version,omitempty"`
	Status       Status      `json:"status"`
	Calibrated   bool        `json:"calibrated"`
	Reason       string      `json:"reason,omitempty"`
	Candidates   []Candidate `json:"candidates"`
	CompletedAt  time.Time   `json:"completed_at"`
}

// Ranker ranks the nodes of a snapshot.
type Ranker interface {
	Name() string
	Rank(ctx context.Context, s *graph.Snapshot) (Result, error)
}

// Composite tries Primary within Budget, guarded by a circuit breaker, and
// falls back to Fallback. Primary may be nil (model not deployed).
type Composite struct {
	Primary  Ranker
	Fallback Ranker
	Budget   time.Duration
	Breaker  *resilience.Breaker
	Now      func() time.Time
}

// Name implements Ranker.
func (c *Composite) Name() string { return "composite" }

// Rank implements Ranker. It never reports a model ranking it did not get.
func (c *Composite) Rank(ctx context.Context, s *graph.Snapshot) (Result, error) {
	now := time.Now
	if c.Now != nil {
		now = c.Now
	}
	reason := "model not configured"
	if c.Primary != nil {
		if c.Breaker == nil || c.Breaker.Allow() {
			pctx, cancel := context.WithTimeout(ctx, c.Budget)
			res, err := c.Primary.Rank(pctx, s)
			cancel()
			if err == nil {
				err = Validate(res, s)
			}
			if c.Breaker != nil {
				c.Breaker.Record(err == nil)
			}
			if err == nil {
				res.CompletedAt = now().UTC()
				return res, nil
			}
			reason = fmt.Sprintf("model failed: %v", err)
		} else {
			reason = "model circuit open"
		}
	}
	if c.Fallback == nil {
		return Result{SnapshotID: s.ID, Method: "none", Status: StatusAbstained,
			Reason: reason, CompletedAt: now().UTC()}, nil
	}
	res, err := c.Fallback.Rank(ctx, s)
	if err != nil {
		return Result{}, fmt.Errorf("fallback ranker: %w", err)
	}
	if res.Reason == "" {
		res.Reason = reason
	} else {
		res.Reason = reason + "; " + res.Reason
	}
	res.CompletedAt = now().UTC()
	return res, nil
}

// Validate rejects malformed rankings: unknown services or non-finite scores.
func Validate(r Result, s *graph.Snapshot) error {
	if r.SnapshotID != s.ID {
		return fmt.Errorf("result for snapshot %q, want %q", r.SnapshotID, s.ID)
	}
	for _, c := range r.Candidates {
		if s.NodeIndex(c.Service) < 0 {
			return fmt.Errorf("unknown candidate service %q", c.Service)
		}
		if math.IsNaN(c.Score) || math.IsInf(c.Score, 0) {
			return fmt.Errorf("non-finite score for %q", c.Service)
		}
		if c.Probability != nil && (*c.Probability < 0 || *c.Probability > 1) {
			return fmt.Errorf("probability out of range for %q", c.Service)
		}
	}
	return nil
}
