// Package sim generates deterministic synthetic telemetry for a small service
// topology with an optional injected fault. It drives the experiment runner,
// tests and the local demo; it is not a substitute for the Kubernetes
// testbed and chaos experiments described in the design.
package sim

import (
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/telemetry"
)

// Topology is a DAG of services; Calls[s] lists the callees of s.
type Topology struct {
	Entry  string
	Calls  map[string][]string
	BaseMs map[string]float64
}

// Shop is a 6-service checkout topology.
func Shop() Topology {
	return Topology{
		Entry: "frontend",
		Calls: map[string][]string{
			"frontend":  {"checkout", "catalog"},
			"checkout":  {"payment", "inventory"},
			"inventory": {"inventory-db"},
			"catalog":   {"inventory-db"},
		},
		BaseMs: map[string]float64{
			"frontend": 8, "checkout": 12, "catalog": 6,
			"payment": 20, "inventory": 5, "inventory-db": 3,
		},
	}
}

// Services returns every service in the topology.
func (t Topology) Services() []string {
	seen := map[string]bool{}
	var out []string
	var walk func(string)
	walk = func(s string) {
		if seen[s] {
			return
		}
		seen[s] = true
		out = append(out, s)
		for _, c := range t.Calls[s] {
			walk(c)
		}
	}
	walk(t.Entry)
	return out
}

// Fault is injected into one service from Start onwards.
type Fault struct {
	Service   string
	Start     time.Time
	LatencyMs float64 // added latency
	ErrorRate float64 // probability the service itself fails a request
	CPU       float64 // added CPU utilisation (0..1)
}

// Config controls generation.
type Config struct {
	Scope    string
	Topology Topology
	Start    time.Time
	Duration time.Duration
	RPS      int // requests per second at the entry service
	Seed     uint64
	Fault    *Fault
}

// Generate returns events in non-decreasing event-time order.
func Generate(cfg Config) []telemetry.Event {
	rng := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x5eed))
	g := &gen{cfg: cfg, rng: rng}
	for sec := 0; sec < int(cfg.Duration/time.Second); sec++ {
		now := cfg.Start.Add(time.Duration(sec) * time.Second)
		for r := 0; r < cfg.RPS; r++ {
			at := now.Add(time.Duration(r) * time.Second / time.Duration(max(cfg.RPS, 1)))
			g.call("", cfg.Topology.Entry, at)
		}
		if sec%5 == 0 {
			for _, s := range cfg.Topology.Services() {
				g.metrics(s, now)
			}
		}
	}
	return g.out
}

type gen struct {
	cfg Config
	rng *rand.Rand
	seq int
	out []telemetry.Event
}

func (g *gen) faulty(service string, at time.Time) *Fault {
	f := g.cfg.Fault
	if f != nil && f.Service == service && !at.Before(f.Start) {
		return f
	}
	return nil
}

// call simulates one request to service and returns (latency, failed).
func (g *gen) call(caller, service string, at time.Time) (float64, bool) {
	lat := g.cfg.Topology.BaseMs[service] * (0.8 + 0.4*g.rng.Float64())
	failed := g.rng.Float64() < 0.001
	if f := g.faulty(service, at); f != nil {
		lat += f.LatencyMs * (0.7 + 0.6*g.rng.Float64())
		if g.rng.Float64() < f.ErrorRate {
			failed = true
		}
	}
	for _, callee := range g.cfg.Topology.Calls[service] {
		cl, cf := g.call(service, callee, at)
		lat += cl
		if cf && g.rng.Float64() < 0.8 { // most downstream failures surface
			failed = true
		}
	}
	g.seq++
	g.out = append(g.out, telemetry.Event{
		ID:            fmt.Sprintf("span-%d", g.seq),
		Scope:         g.cfg.Scope,
		Service:       service,
		Caller:        caller,
		Kind:          telemetry.KindSpan,
		EventTime:     at,
		SchemaVersion: telemetry.SchemaVersion,
		DurationMs:    lat,
		Error:         failed,
	})
	return lat, failed
}

func (g *gen) metrics(service string, at time.Time) {
	cpu := 0.25 + 0.05*g.rng.Float64()
	if f := g.faulty(service, at); f != nil {
		cpu += f.CPU
	}
	g.seq++
	g.out = append(g.out, telemetry.Event{
		ID:            fmt.Sprintf("metric-%d", g.seq),
		Scope:         g.cfg.Scope,
		Service:       service,
		Kind:          telemetry.KindMetric,
		EventTime:     at,
		SchemaVersion: telemetry.SchemaVersion,
		Metrics: map[string]float64{
			"cpu_util":    min(cpu, 1),
			"memory_util": 0.4 + 0.02*g.rng.Float64(),
			"ready":       1,
		},
	})
}
