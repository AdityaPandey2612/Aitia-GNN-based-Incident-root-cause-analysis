// Package telemetry defines normalized telemetry events and the event-time
// windowed aggregation that turns them into fixed-shape model features.
package telemetry

import (
	"errors"
	"fmt"
	"math"
	"time"
)

// SchemaVersion is the normalized event schema version accepted by ingestion.
const SchemaVersion = 1

// Kind distinguishes span (request) events from metric samples.
type Kind string

const (
	KindSpan   Kind = "span"
	KindMetric Kind = "metric"
)

const (
	maxIDLen      = 128
	maxNameLen    = 128
	maxMetricKeys = 64
)

// ErrInvalid wraps every validation failure. Validation errors are permanent
// and must never be retried.
var ErrInvalid = errors.New("invalid event")

// Event is a normalized OpenTelemetry span or metric batch entry.
//
// For a span, Service is the server side that handled the request and Caller,
// when known from a reliable trace relation, is the client service. That
// relation is what builds the directed caller->callee dependency graph.
type Event struct {
	ID            string             `json:"id"`
	Scope         string             `json:"scope"`
	Service       string             `json:"service"`
	Kind          Kind               `json:"kind"`
	EventTime     time.Time          `json:"event_time"`
	SchemaVersion int                `json:"schema_version"`
	Caller        string             `json:"caller,omitempty"`
	DurationMs    float64            `json:"duration_ms,omitempty"`
	Error         bool               `json:"error,omitempty"`
	Timeout       bool               `json:"timeout,omitempty"`
	Metrics       map[string]float64 `json:"metrics,omitempty"`
}

// Validate checks identity, schema version, sizes and finiteness.
func (e Event) Validate() error {
	switch {
	case e.ID == "" || len(e.ID) > maxIDLen:
		return fmt.Errorf("%w: id must be 1..%d bytes", ErrInvalid, maxIDLen)
	case e.Scope == "" || len(e.Scope) > maxNameLen:
		return fmt.Errorf("%w: scope must be 1..%d bytes", ErrInvalid, maxNameLen)
	case e.Service == "" || len(e.Service) > maxNameLen:
		return fmt.Errorf("%w: service must be 1..%d bytes", ErrInvalid, maxNameLen)
	case len(e.Caller) > maxNameLen:
		return fmt.Errorf("%w: caller too long", ErrInvalid)
	case e.Caller == e.Service && e.Caller != "":
		return fmt.Errorf("%w: self-call edges are not recorded", ErrInvalid)
	case e.EventTime.IsZero():
		return fmt.Errorf("%w: event_time is required", ErrInvalid)
	case e.SchemaVersion != SchemaVersion:
		return fmt.Errorf("%w: unsupported schema_version %d", ErrInvalid, e.SchemaVersion)
	}
	switch e.Kind {
	case KindSpan:
		if math.IsNaN(e.DurationMs) || math.IsInf(e.DurationMs, 0) || e.DurationMs < 0 {
			return fmt.Errorf("%w: duration_ms must be finite and >= 0", ErrInvalid)
		}
	case KindMetric:
		if len(e.Metrics) == 0 || len(e.Metrics) > maxMetricKeys {
			return fmt.Errorf("%w: metric events need 1..%d metrics", ErrInvalid, maxMetricKeys)
		}
		for k, v := range e.Metrics {
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return fmt.Errorf("%w: metric %q is not finite", ErrInvalid, k)
			}
		}
	default:
		return fmt.Errorf("%w: unknown kind %q", ErrInvalid, e.Kind)
	}
	return nil
}
