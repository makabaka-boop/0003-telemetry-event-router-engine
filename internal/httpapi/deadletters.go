package httpapi

import (
	"net/http"
	"strings"

	"telemetry-event-router/internal/domain"
)

func (h *Handler) deadLettersHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
		return
	}
	f := domain.DeadLetterFilter{
		Status: r.URL.Query().Get("status"),
		Limit:  parseInt(r.URL.Query().Get("limit")),
		Offset: parseInt(r.URL.Query().Get("offset")),
	}
	items, err := h.query.ListDeadLetters(r.Context(), f)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "INTERNAL", "list dead letters failed", err)
		return
	}
	writeJSON(w, http.StatusOK, items)
}

func (h *Handler) deadLettersIDHandler(w http.ResponseWriter, r *http.Request) {
	if !strings.HasSuffix(r.URL.Path, "/replay") {
		writeError(w, r, http.StatusNotFound, "NOT_FOUND", "not found", nil)
		return
	}
	if r.Method != http.MethodPost {
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
		return
	}
	id, ok := parseIDPath(strings.TrimSuffix(r.URL.Path, "/replay"), "/api/v1/dead-letters/")
	if !ok {
		writeError(w, r, http.StatusNotFound, "NOT_FOUND", "dead letter not found", nil)
		return
	}
	d, err := h.dead.Replay(r.Context(), id)
	if err != nil {
		writeError(w, r, mapStatus(err), errorCode(err), errorMessage(err), err)
		return
	}
	writeJSON(w, http.StatusOK, d)
}
