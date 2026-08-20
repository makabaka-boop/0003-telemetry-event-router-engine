package httpapi

import (
	"net/http"

	"telemetry-event-router/internal/domain"
)

func (h *Handler) tracesHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
		return
	}
	f := domain.TraceFilter{
		EventID:  r.URL.Query().Get("event_id"),
		RuleID:   parseInt64(r.URL.Query().Get("rule_id")),
		DeviceID: r.URL.Query().Get("device_id"),
		Limit:    parseInt(r.URL.Query().Get("limit")),
		Offset:   parseInt(r.URL.Query().Get("offset")),
	}
	f.Start = parseTime(r.URL.Query().Get("start"))
	f.End = parseTime(r.URL.Query().Get("end"))
	traces, err := h.query.ListTraces(r.Context(), f)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "INTERNAL", "list traces failed", err)
		return
	}
	writeJSON(w, http.StatusOK, traces)
}
