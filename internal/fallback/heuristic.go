// Package fallback implements the deterministic ranking used when the model
// is unavailable, slow or overloaded. It combines anomaly magnitude, anomaly
// onset and the "affected caller path" shape: a service that is anomalous
// while its own callees look healthy is a better origin candidate than a
// caller that merely propagates a downstream failure. Scores are heuristic,
// not calibrated probabilities.
package fallback

import (
	"context"
	"fmt"
	"math"
	"sort"

	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/graph"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/inference"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/telemetry"
)

// Heuristic is a deterministic inference.Ranker.
type Heuristic struct {
	// RecentSlots is how many trailing buckets form the "recent" window; the
	// rest of the window is the baseline.
	RecentSlots int
	// MinAnomaly is the z-score below which the ranker abstains.
	MinAnomaly float64
	// TopK bounds the number of candidates returned.
	TopK int
}

// New returns a heuristic with design defaults (30 s recent window).
func New() *Heuristic { return &Heuristic{RecentSlots: 6, MinAnomaly: 3, TopK: 5} }

// Name implements inference.Ranker.
func (h *Heuristic) Name() string { return "heuristic-v1" }

// signal is a feature monitored for anomalies, with a floor on baseline
// spread so a perfectly flat baseline does not explode the z-score.
type signal struct {
	name     string
	minSigma float64
}

var signals = []signal{
	{"error_rate", 0.01},
	{"timeout_rate", 0.01},
	{"latency_p99_ms", 5},
	{"latency_mean_ms", 2},
	{"cpu_util", 0.05},
	{"memory_util", 0.05},
	{"pool_saturation", 0.05},
	{"queue_depth", 1},
	{"restarts", 0.5},
}

const maxZ = 50

type nodeScore struct {
	anomaly  float64
	onset    int // first recent slot with |z| above threshold, or RecentSlots
	evidence []string
}

// Rank implements inference.Ranker.
func (h *Heuristic) Rank(ctx context.Context, s *graph.Snapshot) (inference.Result, error) {
	res := inference.Result{SnapshotID: s.ID, Method: h.Name(), Status: inference.StatusFallback}
	if err := ctx.Err(); err != nil {
		return res, err
	}
	scores := make([]nodeScore, len(s.Nodes))
	for i, n := range s.Nodes {
		scores[i] = h.scoreNode(n)
	}

	// Strongest anomaly among each node's callees (outgoing edges).
	downstream := make([]float64, len(s.Nodes))
	for _, e := range s.Edges {
		downstream[e.Src] = math.Max(downstream[e.Src], scores[e.Dst].anomaly)
	}

	best := 0.0
	cands := make([]inference.Candidate, 0, len(s.Nodes))
	for i, n := range s.Nodes {
		sc := scores[i]
		best = math.Max(best, sc.anomaly)
		if sc.anomaly < h.MinAnomaly {
			continue
		}
		// Explained-away penalty: anomaly that a callee could explain.
		score := sc.anomaly - 0.75*math.Min(sc.anomaly, downstream[i])
		// Earlier onset gets a small bonus.
		score += 0.1 * sc.anomaly * float64(h.RecentSlots-sc.onset) / float64(h.RecentSlots)
		ev := append([]string(nil), sc.evidence...)
		if downstream[i] >= h.MinAnomaly {
			ev = append(ev, fmt.Sprintf("a callee is also anomalous (max z=%.1f)", downstream[i]))
		}
		cands = append(cands, inference.Candidate{Service: n.Service, Score: round(score), Evidence: ev})
	}
	if len(cands) == 0 {
		res.Status = inference.StatusAbstained
		res.Reason = fmt.Sprintf("no service exceeds anomaly threshold (max z=%.1f)", best)
		return res, nil
	}
	sort.SliceStable(cands, func(a, b int) bool {
		if cands[a].Score != cands[b].Score {
			return cands[a].Score > cands[b].Score
		}
		return cands[a].Service < cands[b].Service
	})
	if h.TopK > 0 && len(cands) > h.TopK {
		cands = cands[:h.TopK]
	}
	res.Candidates = cands
	return res, nil
}

func (h *Heuristic) scoreNode(n graph.Node) nodeScore {
	slots := len(n.Values)
	split := slots - h.RecentSlots
	out := nodeScore{onset: h.RecentSlots}
	for _, sig := range signals {
		f := telemetry.FeatureIndex(sig.name)
		if f < 0 {
			continue
		}
		mean, sd, nb := robustStats(n, f, 0, split)
		if nb < 3 {
			continue // not enough healthy history; masked, not guessed
		}
		sd = math.Max(sd, math.Max(sig.minSigma, 0.1*math.Abs(mean)))
		var sum float64
		var nr int
		onset := h.RecentSlots
		for t := split; t < slots; t++ {
			if !n.Mask[t][f] {
				continue
			}
			z := (float64(n.Values[t][f]) - mean) / sd
			sum += z
			nr++
			if z >= h.MinAnomaly && onset == h.RecentSlots {
				onset = t - split
			}
		}
		if nr == 0 {
			continue
		}
		z := math.Min(sum/float64(nr), maxZ)
		if z > out.anomaly {
			out.anomaly = z
		}
		if z >= h.MinAnomaly {
			out.evidence = append(out.evidence, fmt.Sprintf("%s z=%.1f (baseline %.3g)", sig.name, z, mean))
			out.onset = min(out.onset, onset)
		}
	}
	return out
}

// robustStats returns the median and MAD-based sigma (1.4826*MAD) of the
// observed values in [from, to). Robust statistics keep a few anomalous
// buckets at the start of an incident from inflating the baseline.
func robustStats(n graph.Node, f, from, to int) (median, sigma float64, count int) {
	vals := make([]float64, 0, to-from)
	for t := from; t < to; t++ {
		if n.Mask[t][f] {
			vals = append(vals, float64(n.Values[t][f]))
		}
	}
	if len(vals) == 0 {
		return 0, 0, 0
	}
	median = medianOf(vals)
	dev := make([]float64, len(vals))
	for i, v := range vals {
		dev[i] = math.Abs(v - median)
	}
	return median, 1.4826 * medianOf(dev), len(vals)
}

func medianOf(v []float64) float64 {
	sort.Float64s(v)
	m := len(v) / 2
	if len(v)%2 == 1 {
		return v[m]
	}
	return (v[m-1] + v[m]) / 2
}

func round(v float64) float64 { return math.Round(v*1000) / 1000 }
