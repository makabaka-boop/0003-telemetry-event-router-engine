package httpapi

import (
	"net/http"
)

func (h *Handler) alertsHandler(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		limit := parseInt(r.URL.Query().Get("limit"))
		items := h.alerts.List(limit)
		writeJSON(w, http.StatusOK, items)
	default:
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
	}
}
