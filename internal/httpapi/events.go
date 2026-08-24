package httpapi

import (
	"context"
	"net/http"
	"strings"

	"telemetry-event-router/internal/action"
	"telemetry-event-router/internal/domain"
	"telemetry-event-router/internal/service"
)

// eventPostRequest keeps the event payload and the context used by the
// routing pipeline together for the duration of a POST request.
type eventPostRequest struct {
	ctx   context.Context
	input service.AcceptInput
}

func newEventPostRequest(r *http.Request, input service.AcceptInput) eventPostRequest {
	return eventPostRequest{
		ctx:   action.PrepareForwardContext(r.Context()),
		input: input,
	}
}

func (p eventPostRequest) accept(events *service.EventService) (string, error) {
	return events.Accept(p.ctx, p.input)
}

func (h *Handler) eventsHandler(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		var in service.AcceptInput
		if err := decodeJSON(r, &in); err != nil {
			writeError(w, r, http.StatusBadRequest, "BAD_REQUEST", "invalid request body", err)
			return
		}
		post := newEventPostRequest(r, in)
		status, err := post.accept(h.events)
		if err != nil {
			writeError(w, r, mapStatus(err), errorCode(err), errorMessage(err), err)
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]string{"event_id": post.input.EventID, "status": status})
	case http.MethodGet:
		f := domain.EventFilter{
			DeviceID: r.URL.Query().Get("device_id"),
			Limit:    parseInt(r.URL.Query().Get("limit")),
			Offset:   parseInt(r.URL.Query().Get("offset")),
		}
		f.Start = parseTime(r.URL.Query().Get("start"))
		f.End = parseTime(r.URL.Query().Get("end"))
		events, err := h.query.ListEvents(r.Context(), f)
		if err != nil {
			writeError(w, r, http.StatusInternalServerError, "INTERNAL", "query events failed", err)
			return
		}
		writeJSON(w, http.StatusOK, events)
	default:
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
	}
}

func (h *Handler) eventsIDHandler(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path

	// Event replay / re-route sub-resources.
	if strings.HasSuffix(path, "/replay") {
		h.eventReplay(w, r, "/api/v1/events/", "/replay")
		return
	}
	if strings.HasSuffix(path, "/reroute") {
		h.eventReplay(w, r, "/api/v1/events/", "/reroute")
		return
	}

	id, ok := parseIDPath(path, "/api/v1/events/")
	if !ok {
		writeError(w, r, http.StatusNotFound, "NOT_FOUND", "event not found", nil)
		return
	}
	if r.Method != http.MethodGet {
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
		return
	}
	ev, err := h.query.GetEvent(r.Context(), id)
	if err != nil {
		writeError(w, r, mapStatus(err), errorCode(err), errorMessage(err), err)
		return
	}
	writeJSON(w, http.StatusOK, ev)
}

func (h *Handler) eventReplay(w http.ResponseWriter, r *http.Request, prefix, suffix string) {
	if r.Method != http.MethodPost {
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
		return
	}
	path := strings.TrimSuffix(r.URL.Path, suffix)
	id, ok := parseIDPath(path, prefix)
	if !ok {
		writeError(w, r, http.StatusNotFound, "NOT_FOUND", "event not found", nil)
		return
	}
	var err error
	if suffix == "/reroute" {
		_, err = h.events.Reroute(r.Context(), id)
	} else {
		_, err = h.events.Replay(r.Context(), id)
	}
	if err != nil {
		writeError(w, r, mapStatus(err), errorCode(err), errorMessage(err), err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
