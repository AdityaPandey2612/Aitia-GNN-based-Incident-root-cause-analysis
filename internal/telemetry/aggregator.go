package telemetry

import (
	"errors"
	"hash/fnv"
	"sort"
	"sync"
	"time"
)

// Outcome classifies what happened to an observed event.
type Outcome int

const (
	Accepted Outcome = iota
	Duplicate
	Late
)

// ErrScopeMismatch is returned for events of a scope this aggregator does not own.
var ErrScopeMismatch = errors.New("event scope does not match aggregator scope")

// Stats are monotonically increasing counters.
type Stats struct {
	Accepted  uint64 `json:"accepted"`
	Duplicate uint64 `json:"duplicate"`
	Late      uint64 `json:"late"`
	Invalid   uint64 `json:"invalid"`
}

type bucket struct {
	start    int64 // unix seconds of bucket start; 0 means empty
	count    int
	errors   int
	timeouts int
	latSum   float64
	latMax   float64
	samples  []float64
	gauges   map[int]float64
	lastSeen time.Time
}

func (b *bucket) reset(start int64) {
	*b = bucket{start: start, samples: b.samples[:0]}
}

func (b *bucket) addSpan(e Event) {
	b.count++
	if e.Error {
		b.errors++
	}
	if e.Timeout {
		b.timeouts++
	}
	b.latSum += e.DurationMs
	if e.DurationMs > b.latMax {
		b.latMax = e.DurationMs
	}
	// Reservoir sampling (algorithm R) keyed by a hash of the event ID so the
	// result is deterministic under replay.
	if len(b.samples) < maxSamples {
		b.samples = append(b.samples, e.DurationMs)
	} else if j := int(hashString(e.ID) % uint64(b.count)); j < maxSamples {
		b.samples[j] = e.DurationMs
	}
}

type series struct {
	slots    [WindowSlots]bucket
	lastSeen time.Time
}

// slotFor returns the bucket for start, resetting a stale slot. It returns
// nil when the slot already holds a newer bucket (the event is too old).
func (s *series) slotFor(start int64) *bucket {
	b := &s.slots[(start/int64(BucketWidth/time.Second))%WindowSlots]
	switch {
	case b.start == start:
		return b
	case b.start < start:
		b.reset(start)
		return b
	default:
		return nil
	}
}

type edgeKey struct{ caller, callee string }

// Aggregator maintains per-service and per-edge rolling buckets in event time.
// It deduplicates by stable event ID within a bounded horizon and rejects
// events behind the watermark (max event time minus allowed lateness).
type Aggregator struct {
	scope string

	mu           sync.Mutex
	services     map[string]*series // keyed by service
	edges        map[edgeKey]*series
	maxEventTime time.Time
	dedup        *dedupSet
	stats        Stats
}

// NewAggregator creates an aggregator for one scope. dedupCapacity bounds
// the number of remembered event IDs; it should cover the replay horizon.
func NewAggregator(scope string, dedupCapacity int) *Aggregator {
	return &Aggregator{
		scope:    scope,
		services: make(map[string]*series),
		edges:    make(map[edgeKey]*series),
		dedup:    newDedupSet(dedupCapacity),
	}
}

// Scope returns the owned scope.
func (a *Aggregator) Scope() string { return a.scope }

// Observe validates and applies one event.
func (a *Aggregator) Observe(e Event) (Outcome, error) {
	if err := e.Validate(); err != nil {
		a.mu.Lock()
		a.stats.Invalid++
		a.mu.Unlock()
		return Late, err
	}
	if e.Scope != a.scope {
		a.mu.Lock()
		a.stats.Invalid++
		a.mu.Unlock()
		return Late, ErrScopeMismatch
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	if a.dedup.contains(e.ID) {
		a.stats.Duplicate++
		return Duplicate, nil
	}
	// Lateness is judged per service: partitions advance independently, so a
	// fast partition must not make a slower one's events late.
	svc := getOrCreate(a.services, e.Service)
	if !svc.lastSeen.IsZero() && e.EventTime.Before(svc.lastSeen.Add(-Lateness)) {
		a.stats.Late++
		return Late, nil
	}

	start := e.EventTime.Truncate(BucketWidth).Unix()
	b := svc.slotFor(start)
	if b == nil {
		a.stats.Late++
		return Late, nil
	}
	switch e.Kind {
	case KindSpan:
		b.addSpan(e)
		if e.Caller != "" {
			// Make sure the caller exists as a node even if it emits nothing.
			getOrCreate(a.services, e.Caller)
			edge := getOrCreate(a.edges, edgeKey{caller: e.Caller, callee: e.Service})
			if eb := edge.slotFor(start); eb != nil {
				eb.addSpan(e)
			}
			if e.EventTime.After(edge.lastSeen) {
				edge.lastSeen = e.EventTime
			}
		}
	case KindMetric:
		if b.gauges == nil {
			b.gauges = make(map[int]float64, len(e.Metrics))
		}
		for name, v := range e.Metrics {
			if i := FeatureIndex(name); i > fLatencyP99 {
				b.gauges[i] = v // last write wins within a bucket
			}
		}
	}
	if e.EventTime.After(svc.lastSeen) {
		svc.lastSeen = e.EventTime
	}
	if e.EventTime.After(a.maxEventTime) {
		a.maxEventTime = e.EventTime
	}
	a.dedup.add(e.ID)
	a.stats.Accepted++
	return Accepted, nil
}

func getOrCreate[K comparable](m map[K]*series, k K) *series {
	s, ok := m[k]
	if !ok {
		s = &series{}
		m[k] = s
	}
	return s
}

// Watermark is the event time before which buckets are considered closed:
// the minimum per-service progress minus allowed lateness, over services
// active within IdleTimeout of the newest event (idle sources do not stall
// it). It is the zero time until any event has been accepted.
func (a *Aggregator) Watermark() time.Time {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.maxEventTime.IsZero() {
		return time.Time{}
	}
	wm := a.maxEventTime
	for _, s := range a.services {
		if !s.lastSeen.IsZero() && a.maxEventTime.Sub(s.lastSeen) <= IdleTimeout && s.lastSeen.Before(wm) {
			wm = s.lastSeen
		}
	}
	return wm.Add(-Lateness)
}

// Stats returns a copy of the counters.
func (a *Aggregator) Stats() Stats {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.stats
}

// NodeWindow is the [WindowSlots][NumFeatures] feature matrix of a service.
type NodeWindow struct {
	Service string
	Values  [][]float32
	Mask    [][]bool
}

// EdgeStats summarizes the recent EdgeHorizonSlots buckets of one dependency.
type EdgeStats struct {
	Caller, Callee string
	Values         []float32
	Mask           []bool
}

// Windows returns the closed window ending at cutoff for every known service,
// sorted by service name. cutoff is truncated to the bucket width.
func (a *Aggregator) Windows(cutoff time.Time) []NodeWindow {
	end := cutoff.Truncate(BucketWidth).Unix()
	width := int64(BucketWidth / time.Second)

	a.mu.Lock()
	defer a.mu.Unlock()

	names := make([]string, 0, len(a.services))
	for k := range a.services {
		names = append(names, k)
	}
	sort.Strings(names)

	out := make([]NodeWindow, 0, len(names))
	for _, name := range names {
		s := a.services[name]
		w := NodeWindow{Service: name, Values: make([][]float32, WindowSlots), Mask: make([][]bool, WindowSlots)}
		for t := 0; t < WindowSlots; t++ {
			w.Values[t] = make([]float32, NumFeatures)
			w.Mask[t] = make([]bool, NumFeatures)
			start := end - int64(WindowSlots-t)*width
			b := &s.slots[(start/width)%WindowSlots]
			if start < 0 || b.start != start {
				continue
			}
			fillSpanFeatures(b, w.Values[t], w.Mask[t])
			for i, v := range b.gauges {
				w.Values[t][i] = float32(v)
				w.Mask[t][i] = true
			}
		}
		out = append(out, w)
	}
	return out
}

// Edges returns edges observed within EdgeTTL of cutoff, sorted by endpoints.
func (a *Aggregator) Edges(cutoff time.Time) []EdgeStats {
	end := cutoff.Truncate(BucketWidth).Unix()
	width := int64(BucketWidth / time.Second)

	a.mu.Lock()
	defer a.mu.Unlock()

	keys := make([]edgeKey, 0, len(a.edges))
	for k, s := range a.edges {
		if s.lastSeen.IsZero() || cutoff.Sub(s.lastSeen) > EdgeTTL {
			continue
		}
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].caller != keys[j].caller {
			return keys[i].caller < keys[j].caller
		}
		return keys[i].callee < keys[j].callee
	})

	out := make([]EdgeStats, 0, len(keys))
	for _, k := range keys {
		s := a.edges[k]
		var agg bucket
		for t := 1; t <= EdgeHorizonSlots; t++ {
			start := end - int64(t)*width
			b := &s.slots[(start/width)%WindowSlots]
			if start < 0 || b.start != start {
				continue
			}
			agg.count += b.count
			agg.errors += b.errors
			agg.timeouts += b.timeouts
			agg.latSum += b.latSum
			if b.latMax > agg.latMax {
				agg.latMax = b.latMax
			}
			agg.samples = append(agg.samples, b.samples...)
		}
		es := EdgeStats{Caller: k.caller, Callee: k.callee,
			Values: make([]float32, NumEdgeFeatures), Mask: make([]bool, NumEdgeFeatures)}
		fillSpanFeatures(&agg, es.Values[:8], es.Mask[:8])
		if agg.count > 0 {
			es.Values[0] = float32(float64(agg.count) / (EdgeHorizonSlots * BucketWidth.Seconds()))
		}
		es.Values[8], es.Mask[8] = float32(agg.count), true
		es.Values[9], es.Mask[9] = float32(max(0, cutoff.Sub(s.lastSeen).Seconds())), true
		out = append(out, es)
	}
	return out
}

// fillSpanFeatures writes the first eight (span-derived) features. They are
// masked when the bucket had no requests.
func fillSpanFeatures(b *bucket, v []float32, m []bool) {
	if b.count == 0 {
		return
	}
	n := float64(b.count)
	v[fRequestRate] = float32(n / BucketWidth.Seconds())
	v[fErrorRate] = float32(float64(b.errors) / n)
	v[fTimeoutRate] = float32(float64(b.timeouts) / n)
	v[fLatencyMean] = float32(b.latSum / n)
	v[fLatencyMax] = float32(b.latMax)
	for i := fRequestRate; i <= fLatencyMax; i++ {
		m[i] = true
	}
	if len(b.samples) > 0 {
		s := append([]float64(nil), b.samples...)
		sort.Float64s(s)
		v[fLatencyP50], m[fLatencyP50] = float32(quantile(s, 0.50)), true
		v[fLatencyP95], m[fLatencyP95] = float32(quantile(s, 0.95)), true
		v[fLatencyP99], m[fLatencyP99] = float32(quantile(s, 0.99)), true
	}
}

// quantile uses nearest-rank on sorted samples.
func quantile(sorted []float64, q float64) float64 {
	idx := int(q*float64(len(sorted))+0.5) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func hashString(s string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s))
	return h.Sum64()
}

// dedupSet is a bounded FIFO set of event IDs.
type dedupSet struct {
	ids  map[string]struct{}
	ring []string
	next int
}

func newDedupSet(capacity int) *dedupSet {
	if capacity < 1 {
		capacity = 1
	}
	return &dedupSet{ids: make(map[string]struct{}, capacity), ring: make([]string, capacity)}
}

func (d *dedupSet) contains(id string) bool { _, ok := d.ids[id]; return ok }

func (d *dedupSet) add(id string) {
	if old := d.ring[d.next]; old != "" {
		delete(d.ids, old)
	}
	d.ring[d.next] = id
	d.ids[id] = struct{}{}
	d.next = (d.next + 1) % len(d.ring)
}
