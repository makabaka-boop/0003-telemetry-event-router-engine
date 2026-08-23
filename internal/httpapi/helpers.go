package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"telemetry-event-router/internal/domain"
)

func decodeJSON(r *http.Request, v any) error {
	defer r.Body.Close()
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

type errorBody struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Details   string `json:"details"`
	RequestID string `json:"request_id"`
}

func writeError(w http.ResponseWriter, r *http.Request, code int, ec, msg string, err error) {
	details := ""
	if err != nil {
		details = err.Error()
	}
	writeJSON(w, code, errorBody{Code: ec, Message: msg, Details: details, RequestID: requestID(r.Context())})
}

func mapStatus(err error) int {
	switch {
	case errors.Is(err, domain.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, domain.ErrConflict):
		return http.StatusConflict
	case errors.Is(err, domain.ErrValidation):
		return http.StatusUnprocessableEntity
	case errors.Is(err, domain.ErrUnavailable):
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

func errorCode(err error) string {
	switch {
	case errors.Is(err, domain.ErrNotFound):
		return "NOT_FOUND"
	case errors.Is(err, domain.ErrConflict):
		return "CONFLICT"
	case errors.Is(err, domain.ErrValidation):
		return "VALIDATION_ERROR"
	case errors.Is(err, domain.ErrUnavailable):
		return "UNAVAILABLE"
	default:
		return "INTERNAL"
	}
}

func errorMessage(err error) string {
	switch {
	case errors.Is(err, domain.ErrNotFound):
		return "resource not found"
	case errors.Is(err, domain.ErrConflict):
		return "resource already exists"
	case errors.Is(err, domain.ErrValidation):
		return "validation failed"
	case errors.Is(err, domain.ErrUnavailable):
		return "dependency unavailable"
	default:
		return "internal error"
	}
}

func parseIDPath(path, prefix string) (int64, bool) {
	rest := strings.TrimPrefix(path, prefix)
	parts := strings.Split(rest, "/")
	if len(parts) == 0 || parts[0] == "" {
		return 0, false
	}
	id, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}

func parseInt(s string) int {
	if s == "" {
		return 0
	}
	n, _ := strconv.Atoi(s)
	return n
}

func parseInt64(s string) int64 {
	if s == "" {
		return 0
	}
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

// rawJSON wraps a pre-serialized JSON document so writeJSON emits it verbatim.
type rawJSON []byte

func (r rawJSON) MarshalJSON() ([]byte, error) { return r, nil }

// eventFromDryRunInput builds a domain.Event from a dry-run request body.
func eventFromDryRunInput(in struct {
	EventID         string            `json:"event_id"`
	SourceGatewayID string            `json:"source_gateway_id"`
	DeviceID        string            `json:"device_id"`
	DeviceType      string            `json:"device_type"`
	Metric          string            `json:"metric"`
	Value           float64           `json:"value"`
	Labels          map[string]string `json:"labels"`
}) (domain.Event, error) {
	labels, err := json.Marshal(in.Labels)
	if err != nil {
		return domain.Event{}, err
	}
	if in.EventID == "" || in.DeviceType == "" || in.Metric == "" {
		return domain.Event{}, domain.ErrValidation
	}
	return domain.Event{
		EventID:         in.EventID,
		SourceGatewayID: in.SourceGatewayID,
		DeviceID:        in.DeviceID,
		DeviceType:      in.DeviceType,
		Metric:          in.Metric,
		Value:           in.Value,
		Labels:          labels,
	}, nil
}

func parseTime(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}
	}
	return t
}
