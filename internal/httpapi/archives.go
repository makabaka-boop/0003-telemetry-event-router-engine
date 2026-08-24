package httpapi

import (
	"net/http"

	"telemetry-event-router/internal/domain"
)

func (h *Handler) archivesHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
		return
	}
	f := domain.ArchiveFilter{
		EventID: r.URL.Query().Get("event_id"),
		Target:  r.URL.Query().Get("target"),
		Limit:   parseInt(r.URL.Query().Get("limit")),
		Offset:  parseInt(r.URL.Query().Get("offset")),
	}
	f.Start = parseTime(r.URL.Query().Get("start"))
	f.End = parseTime(r.URL.Query().Get("end"))
	items, err := h.query.ListArchives(r.Context(), f)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "INTERNAL", "list archives failed", err)
		return
	}
	writeJSON(w, http.StatusOK, items)
}
