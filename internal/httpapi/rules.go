package httpapi

import (
	"net/http"
	"strings"

	"telemetry-event-router/internal/service"
)

func (h *Handler) rulesHandler(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		if r.URL.Query().Get("import") == "true" {
			h.importRule(w, r)
			return
		}
		var in service.RuleInput
		if err := decodeJSON(r, &in); err != nil {
			writeError(w, r, http.StatusBadRequest, "BAD_REQUEST", "invalid request body", err)
			return
		}
		rule, err := h.rules.Create(r.Context(), in, changeInput(r))
		if err != nil {
			writeError(w, r, mapStatus(err), errorCode(err), errorMessage(err), err)
			return
		}
		writeJSON(w, http.StatusCreated, rule)
	case http.MethodGet:
		rules, err := h.rules.List(r.Context())
		if err != nil {
			writeError(w, r, http.StatusInternalServerError, "INTERNAL", "list rules failed", err)
			return
		}
		writeJSON(w, http.StatusOK, rules)
	default:
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
	}
}

func (h *Handler) importRule(w http.ResponseWriter, r *http.Request) {
	var in service.ImportInput
	if err := decodeJSON(r, &in); err != nil {
		writeError(w, r, http.StatusBadRequest, "BAD_REQUEST", "invalid request body", err)
		return
	}
	rule, err := h.rules.Import(r.Context(), in, changeInput(r))
	if err != nil {
		writeError(w, r, mapStatus(err), errorCode(err), errorMessage(err), err)
		return
	}
	writeJSON(w, http.StatusCreated, rule)
}

func (h *Handler) rulesIDHandler(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path

	if strings.HasSuffix(path, "/history") {
		h.ruleHistory(w, r)
		return
	}
	if strings.HasSuffix(path, "/disable") {
		h.ruleDisable(w, r)
		return
	}
	if strings.HasSuffix(path, "/publish") {
		h.rulePublish(w, r)
		return
	}
	if strings.HasSuffix(path, "/archive") {
		h.ruleArchive(w, r)
		return
	}
	if strings.HasSuffix(path, "/export") {
		h.ruleExport(w, r)
		return
	}
	if strings.HasSuffix(path, "/dry-run") {
		h.ruleDryRun(w, r)
		return
	}

	id, ok := parseIDPath(path, "/api/v1/rules/")
	if !ok {
		writeError(w, r, http.StatusNotFound, "NOT_FOUND", "rule not found", nil)
		return
	}
	switch r.Method {
	case http.MethodGet:
		rule, err := h.rules.Get(r.Context(), id)
		if err != nil {
			writeError(w, r, mapStatus(err), errorCode(err), errorMessage(err), err)
			return
		}
		writeJSON(w, http.StatusOK, rule)
	case http.MethodPut:
		var in service.RuleInput
		if err := decodeJSON(r, &in); err != nil {
			writeError(w, r, http.StatusBadRequest, "BAD_REQUEST", "invalid request body", err)
			return
		}
		rule, err := h.rules.Update(r.Context(), id, in, changeInput(r))
		if err != nil {
			writeError(w, r, mapStatus(err), errorCode(err), errorMessage(err), err)
			return
		}
		writeJSON(w, http.StatusOK, rule)
	default:
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
	}
}

func (h *Handler) ruleHistory(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
		return
	}
	id, ok := parseIDPath(strings.TrimSuffix(r.URL.Path, "/history"), "/api/v1/rules/")
	if !ok {
		writeError(w, r, http.StatusNotFound, "NOT_FOUND", "rule not found", nil)
		return
	}
	hist, err := h.rules.History(r.Context(), id)
	if err != nil {
		writeError(w, r, mapStatus(err), errorCode(err), errorMessage(err), err)
		return
	}
	writeJSON(w, http.StatusOK, hist)
}

func (h *Handler) ruleDisable(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
		return
	}
	id, ok := parseIDPath(strings.TrimSuffix(r.URL.Path, "/disable"), "/api/v1/rules/")
	if !ok {
		writeError(w, r, http.StatusNotFound, "NOT_FOUND", "rule not found", nil)
		return
	}
	rule, err := h.rules.Disable(r.Context(), id, changeInput(r))
	if err != nil {
		writeError(w, r, mapStatus(err), errorCode(err), errorMessage(err), err)
		return
	}
	writeJSON(w, http.StatusOK, rule)
}

func (h *Handler) rulePublish(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
		return
	}
	id, ok := parseIDPath(strings.TrimSuffix(r.URL.Path, "/publish"), "/api/v1/rules/")
	if !ok {
		writeError(w, r, http.StatusNotFound, "NOT_FOUND", "rule not found", nil)
		return
	}
	rule, err := h.rules.Publish(r.Context(), id, changeInput(r))
	if err != nil {
		writeError(w, r, mapStatus(err), errorCode(err), errorMessage(err), err)
		return
	}
	writeJSON(w, http.StatusOK, rule)
}

func (h *Handler) ruleArchive(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
		return
	}
	id, ok := parseIDPath(strings.TrimSuffix(r.URL.Path, "/archive"), "/api/v1/rules/")
	if !ok {
		writeError(w, r, http.StatusNotFound, "NOT_FOUND", "rule not found", nil)
		return
	}
	rule, err := h.rules.Archive(r.Context(), id, changeInput(r))
	if err != nil {
		writeError(w, r, mapStatus(err), errorCode(err), errorMessage(err), err)
		return
	}
	writeJSON(w, http.StatusOK, rule)
}

func (h *Handler) ruleExport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
		return
	}
	id, ok := parseIDPath(strings.TrimSuffix(r.URL.Path, "/export"), "/api/v1/rules/")
	if !ok {
		writeError(w, r, http.StatusNotFound, "NOT_FOUND", "rule not found", nil)
		return
	}
	doc, err := h.rules.Export(r.Context(), id)
	if err != nil {
		writeError(w, r, mapStatus(err), errorCode(err), errorMessage(err), err)
		return
	}
	writeJSON(w, http.StatusOK, jsonRawMessageBody(doc))
}

func (h *Handler) ruleDryRun(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed", nil)
		return
	}
	id, ok := parseIDPath(strings.TrimSuffix(r.URL.Path, "/dry-run"), "/api/v1/rules/")
	if !ok {
		writeError(w, r, http.StatusNotFound, "NOT_FOUND", "rule not found", nil)
		return
	}
	var in struct {
		EventID         string            `json:"event_id"`
		SourceGatewayID string            `json:"source_gateway_id"`
		DeviceID        string            `json:"device_id"`
		DeviceType      string            `json:"device_type"`
		Metric          string            `json:"metric"`
		Value           float64           `json:"value"`
		Labels          map[string]string `json:"labels"`
	}
	if err := decodeJSON(r, &in); err != nil {
		writeError(w, r, http.StatusBadRequest, "BAD_REQUEST", "invalid request body", err)
		return
	}
	ev, err := eventFromDryRunInput(in)
	if err != nil {
		writeError(w, r, http.StatusUnprocessableEntity, "VALIDATION_ERROR", "invalid dry-run event", err)
		return
	}
	result, err := h.rules.DryRun(r.Context(), id, ev)
	if err != nil {
		writeError(w, r, mapStatus(err), errorCode(err), errorMessage(err), err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func changeInput(r *http.Request) service.ChangeInput {
	return service.ChangeInput{
		ChangeReason: r.URL.Query().Get("reason"),
		ChangedBy:    r.URL.Query().Get("by"),
	}
}

func jsonRawMessageBody(doc []byte) any {
	// Return the raw JSON body verbatim.
	return rawJSON(doc)
}
