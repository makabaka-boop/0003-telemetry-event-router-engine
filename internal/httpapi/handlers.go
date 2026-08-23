// Package httpapi implements HTTP routing, handlers, middleware and error mapping.
package httpapi

import (
	"net/http"

	"telemetry-event-router/internal/service"
)

// Handler bundles all service dependencies for the HTTP layer.
type Handler struct {
	events  *service.EventService
	rules   *service.RuleService
	query   *service.QueryService
	dead    *service.DeadLetterService
	alerts  *service.AlertService
	version string
}

// NewHandler builds the HTTP handler with all services.
func NewHandler(events *service.EventService, rules *service.RuleService, query *service.QueryService, dead *service.DeadLetterService, alerts *service.AlertService, version string) *Handler {
	return &Handler{events: events, rules: rules, query: query, dead: dead, alerts: alerts, version: version}
}

// Router returns the http.Handler with all routes registered.
func (h *Handler) Router() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", h.healthz)
	mux.HandleFunc("/api/v1/events", h.eventsHandler)
	mux.HandleFunc("/api/v1/events/", h.eventsIDHandler)
	mux.HandleFunc("/api/v1/rules", h.rulesHandler)
	mux.HandleFunc("/api/v1/rules/", h.rulesIDHandler)
	mux.HandleFunc("/api/v1/traces", h.tracesHandler)
	mux.HandleFunc("/api/v1/dead-letters", h.deadLettersHandler)
	mux.HandleFunc("/api/v1/dead-letters/", h.deadLettersIDHandler)
	mux.HandleFunc("/api/v1/archives", h.archivesHandler)
	mux.HandleFunc("/api/v1/alerts", h.alertsHandler)
	mux.HandleFunc("/api/v1/audit", h.auditHandler)
	return withRequestID(logging(mux))
}

func (h *Handler) healthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "version": h.version})
}
