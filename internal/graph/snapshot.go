// Package graph assembles immutable service-dependency snapshots: ordered
// nodes with [WindowSlots][NumFeatures] features and masks, plus directed
// caller->callee edges with edge features. Snapshots are the unit of
// diagnosis; a diagnosis job is keyed by (incident, snapshot, model version).
package graph

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/telemetry"
)

// SchemaVersion of the snapshot layout sent to rankers.
const SchemaVersion = 1

var (
	// ErrNoData means no closed telemetry window exists yet.
	ErrNoData = errors.New("no telemetry available for snapshot")
	// ErrTooLarge means the graph exceeds the configured node limit.
	ErrTooLarge = errors.New("graph exceeds node limit")
)

// Node is one service with its feature window.
type Node struct {
	Service string      `json:"service"`
	Values  [][]float32 `json:"values"`
	Mask    [][]bool    `json:"mask"`
}

// Edge is a directed dependency Src (caller) -> Dst (callee), as node indices.
type Edge struct {
	Src    int       `json:"src"`
	Dst    int       `json:"dst"`
	Values []float32 `json:"values"`
	Mask   []bool    `json:"mask"`
}

// Snapshot is immutable once built; do not mutate the slices.
type Snapshot struct {
	ID            string    `json:"id"`
	Scope         string    `json:"scope"`
	Cutoff        time.Time `json:"cutoff"`
	SchemaVersion int       `json:"schema_version"`
	Nodes         []Node    `json:"nodes"`
	Edges         []Edge    `json:"edges"`
}

// NodeIndex returns the index of a service or -1.
func (s *Snapshot) NodeIndex(service string) int {
	for i, n := range s.Nodes {
		if n.Service == service {
			return i
		}
	}
	return -1
}

// SnapshotID is deterministic in (scope, cutoff, schema) so that repeated
// triggers for the same window map to the same diagnosis job.
func SnapshotID(scope string, cutoff time.Time) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%d|%d", scope, cutoff.UTC().UnixNano(), SchemaVersion)))
	return "snap-" + hex.EncodeToString(sum[:8])
}

// Build creates a snapshot of the closed window ending at cutoff.
func Build(agg *telemetry.Aggregator, cutoff time.Time, maxNodes int) (*Snapshot, error) {
	cutoff = cutoff.Truncate(telemetry.BucketWidth).UTC()
	windows := agg.Windows(cutoff)
	if len(windows) == 0 {
		return nil, ErrNoData
	}
	if maxNodes > 0 && len(windows) > maxNodes {
		return nil, fmt.Errorf("%w: %d > %d", ErrTooLarge, len(windows), maxNodes)
	}
	s := &Snapshot{
		ID:            SnapshotID(agg.Scope(), cutoff),
		Scope:         agg.Scope(),
		Cutoff:        cutoff,
		SchemaVersion: SchemaVersion,
		Nodes:         make([]Node, len(windows)),
	}
	idx := make(map[string]int, len(windows))
	for i, w := range windows {
		s.Nodes[i] = Node{Service: w.Service, Values: w.Values, Mask: w.Mask}
		idx[w.Service] = i
	}
	for _, e := range agg.Edges(cutoff) {
		src, ok1 := idx[e.Caller]
		dst, ok2 := idx[e.Callee]
		if !ok1 || !ok2 {
			continue // endpoints always exist as nodes; defensive
		}
		s.Edges = append(s.Edges, Edge{Src: src, Dst: dst, Values: e.Values, Mask: e.Mask})
	}
	return s, nil
}

// Engine produces snapshots from a live aggregator at its watermark.
type Engine struct {
	Agg      *telemetry.Aggregator
	MaxNodes int
}

// Snapshot builds a snapshot at the current watermark.
func (e *Engine) Snapshot(ctx context.Context) (*Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	wm := e.Agg.Watermark()
	if wm.IsZero() {
		return nil, ErrNoData
	}
	return Build(e.Agg, wm, e.MaxNodes)
}
