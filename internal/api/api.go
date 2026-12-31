// Package api serves the public read-only API and the private ingestion
// endpoints (Alertmanager webhook, telemetry batches). The two are mounted on
// separate listeners so the public surface can never mutate state.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/incident"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/inference"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/telemetry"
)

const (
	maxBodyBytes  = 4 << 20
	maxBatch      = 5000
	maxPageSize   = 200
	defaultPage   = 50
	maxTimeline   = 1000
	requestBudget = 5 * time.Second
)

// Server holds dependencies for both muxes.
type Server struct {
	Store      incident.Store
	Reconciler *incident.Reconciler
	Pipeline   *telemetry.Pipeline
	Aggregator *telemetry.Aggregator
	Scope      string
	Ready      func(ctx context.Context) error
	Log        *slog.Logger
}

// Public returns the read-only handler.
func (s *Server) Public() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.HandleFunc("GET /api/v1/incidents", s.listIncidents)
	mux.HandleFunc("GET /api/v1/incidents/{id}", s.getIncident)
	return withTimeout(mux)
}

// Internal returns the private handler (never expose publicly).
func (s *Server) Internal() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /internal/v1/alerts", s.alertmanagerWebhook)
	mux.HandleFunc("POST /internal/v1/telemetry", s.ingestTelemetry)
	mux.HandleFunc("GET /internal/v1/stats", s.stats)
	return withTimeout(mux)
}

func withTimeout(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), requestBudget)
		defer cancel()
		h.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	if s.Ready != nil {
		if err := s.Ready(r.Context()); err != nil {
			writeErr(w, http.StatusServiceUnavailable, err.Error())
			return
		}
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) listIncidents(w http.ResponseWriter, r *http.Request) {
	day := time.Now().UTC()
	if d := r.URL.Query().Get("day"); d != "" {
		t, err := time.Parse(time.DateOnly, d)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "day must be YYYY-MM-DD")
			return
		}
		day = t
	}
	limit := defaultPage
	if l := r.URL.Query().Get("limit"); l != "" {
		n, err := strconv.Atoi(l)
		if err != nil || n < 1 || n > maxPageSize {
			writeErr(w, http.StatusBadRequest, "limit must be 1..200")
			return
		}
		limit = n
	}
	out, err := s.Store.ListIncidents(r.Context(), s.Scope, day, limit)
	if err != nil {
		s.storeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"scope": s.Scope, "day": day.Format(time.DateOnly), "incidents": out})
}

type incidentView struct {
	Incident  incident.Incident        `json:"incident"`
	Diagnosis *inference.Result        `json:"diagnosis,omitempty"`
	Timeline  []incident.TimelineEvent `json:"timeline"`
}

func (s *Server) getIncident(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	inc, err := s.Store.GetIncident(r.Context(), s.Scope, id)
	if err != nil {
		s.storeErr(w, err)
		return
	}
	tl, err := s.Store.Timeline(r.Context(), s.Scope, id, maxTimeline)
	if err != nil {
		s.storeErr(w, err)
		return
	}
	view := incidentView{Incident: inc, Timeline: tl}
	if inc.LatestJob != "" {
		job, err := s.Store.GetJob(r.Context(), incident.JobKey{Scope: s.Scope, IncidentID: id, RecordKey: inc.LatestJob})
		if err == nil && job.Status == incident.JobCompleted {
			var res inference.Result
			if json.Unmarshal(job.Payload, &res) == nil {
				view.Diagnosis = &res
			}
		}
	}
	writeJSON(w, http.StatusOK, view)
}

// alertmanagerPayload is the subset of the Alertmanager webhook v4 payload we use.
type alertmanagerPayload struct {
	Alerts []struct {
		Status      string            `json:"status"`
		Labels      map[string]string `json:"labels"`
		Annotations map[string]string `json:"annotations"`
		StartsAt    time.Time         `json:"startsAt"`
		Fingerprint string            `json:"fingerprint"`
	} `json:"alerts"`
}

func (s *Server) alertmanagerWebhook(w http.ResponseWriter, r *http.Request) {
	var p alertmanagerPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&p); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid alertmanager payload")
		return
	}
	ids := make([]string, 0, len(p.Alerts))
	for _, a := range p.Alerts {
		scope := a.Labels["scope"]
		if scope == "" {
			scope = s.Scope
		}
		if scope != s.Scope {
			continue
		}
		id, err := s.Reconciler.HandleAlert(r.Context(), incident.Alert{
			Scope: scope, Name: a.Labels["alertname"], Fingerprint: a.Fingerprint,
			SLO: a.Labels["slo"], Summary: a.Annotations["summary"],
			StartsAt: a.StartsAt, Firing: a.Status == "firing",
		})
		if err != nil {
			// Non-2xx makes Alertmanager retry; handling is idempotent.
			s.Log.Error("alert handling failed", "err", err)
			writeErr(w, http.StatusServiceUnavailable, "alert not durably recorded")
			return
		}
		ids = append(ids, id)
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"incidents": ids})
}

func (s *Server) ingestTelemetry(w http.ResponseWriter, r *http.Request) {
	var batch []telemetry.Event
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&batch); err != nil {
		writeErr(w, http.StatusBadRequest, "body must be a JSON array of events")
		return
	}
	if len(batch) > maxBatch {
		writeErr(w, http.StatusRequestEntityTooLarge, "batch too large")
		return
	}
	var accepted, invalid, rejected int
	for _, e := range batch {
		switch err := s.Pipeline.Submit(e); {
		case err == nil:
			accepted++
		case errors.Is(err, telemetry.ErrOverloaded):
			rejected++
		default:
			invalid++
		}
	}
	status := http.StatusAccepted
	if rejected > 0 {
		status = http.StatusTooManyRequests
		w.Header().Set("Retry-After", "1")
	}
	writeJSON(w, status, map[string]int{"accepted": accepted, "invalid": invalid, "rejected": rejected})
}

func (s *Server) stats(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"telemetry":        s.Aggregator.Stats(),
		"pipeline_queue":   s.Pipeline.QueueDepth(),
		"pipeline_rejects": s.Pipeline.Rejected(),
		"watermark":        s.Aggregator.Watermark(),
		"reconciler":       s.Reconciler.Stats(),
	})
}

func (s *Server) storeErr(w http.ResponseWriter, err error) {
	if errors.Is(err, incident.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "not found")
		return
	}
	s.Log.Warn("store unavailable", "err", err)
	writeErr(w, http.StatusServiceUnavailable, "incident store unavailable")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
