package httpapi

import (
	"net/http"

	"telemetry-event-router/internal/domain"
)

func (h *Handler) auditHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
		return
	}
	f := domain.AuditFilter{
		EventType:  r.URL.Query().Get("event_type"),
		EntityType: r.URL.Query().Get("entity_type"),
		EntityID:   r.URL.Query().Get("entity_id"),
		Limit:      parseInt(r.URL.Query().Get("limit")),
		Offset:     parseInt(r.URL.Query().Get("offset")),
	}
	f.Start = parseTime(r.URL.Query().Get("start"))
	f.End = parseTime(r.URL.Query().Get("end"))
	items, err := h.query.ListAudit(r.Context(), f)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "INTERNAL", "list audit log failed", err)
		return
	}
	writeJSON(w, http.StatusOK, items)
}
