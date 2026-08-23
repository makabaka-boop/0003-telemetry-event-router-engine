package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"telemetry-event-router/internal/action"
	"telemetry-event-router/internal/domain"
	"telemetry-event-router/internal/service"
	"telemetry-event-router/internal/store/sqlite"
)

func newTestHandler(t *testing.T) http.Handler {
	t.Helper()
	db, err := sqlite.New(t.TempDir() + "/test.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	eventStore, ruleStore, traceStore, deadStore, archiveStore, alertStore, auditStore := db.Stores()

	archiver := action.NewArchiveWriter(archiveStore)
	alerter := action.NewAlerter(action.AlertPolicy{DeadBand: time.Hour, RepeatWindow: time.Hour})
	alerter.SetOnAccept(func(target string, payload []byte) {
		if ev, ok := decodeTestEvent(payload); ok {
			_ = alertStore.Create(context.Background(), &domain.Alert{
				EventID:   ev.EventID,
				DeviceID:  ev.DeviceID,
				Metric:    ev.Metric,
				Value:     ev.Value,
				Target:    target,
				Payload:   payload,
				CreatedAt: time.Now().UTC(),
			})
		}
	})
	forwarder := action.NewForwarder(nil, nil)
	reg := action.NewRegistry(forwarder, archiver, alerter)
	audit := service.NewAuditService(auditStore)
	alertCenter := service.NewAlertService()

	ev := service.NewEventService(eventStore, ruleStore, traceStore, deadStore, reg, nil, audit)
	rs := service.NewRuleService(ruleStore, audit)
	qs := service.NewQueryService(eventStore, traceStore, deadStore, archiveStore, auditStore)
	ds := service.NewDeadLetterService(deadStore, reg, audit)
	return NewHandler(ev, rs, qs, ds, alertCenter, "test").Router()
}

func decodeTestEvent(payload []byte) (domain.Event, bool) {
	var ev domain.Event
	if err := json.Unmarshal(payload, &ev); err != nil {
		return domain.Event{}, false
	}
	return ev, true
}

func doReq(t *testing.T, h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	var rd *bytes.Reader
	if body != "" {
		rd = bytes.NewReader([]byte(body))
	} else {
		rd = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, path, rd)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

type delayedFirstTransport struct {
	requests   int32
	firstDelay time.Duration
}

func (t *delayedFirstTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	attempt := atomic.AddInt32(&t.requests, 1)
	if attempt == 1 {
		timer := time.NewTimer(t.firstDelay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     "200 OK",
		Header:     make(http.Header),
		Body:       http.NoBody,
		Request:    req,
	}, nil
}

func newForwardRetryHandler(t *testing.T, transport http.RoundTripper) (http.Handler, *service.QueryService) {
	t.Helper()
	db, err := sqlite.New(t.TempDir() + "/test.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	eventStore, ruleStore, traceStore, deadStore, archiveStore, _, auditStore := db.Stores()

	forwarder := action.NewForwarder(nil, nil)
	forwarder.Client = &http.Client{Transport: transport}
	archiver := action.NewArchiveWriter(archiveStore)
	alerter := action.NewAlerter(action.AlertPolicy{DeadBand: time.Hour, RepeatWindow: time.Hour})
	registry := action.NewRegistry(forwarder, archiver, alerter)
	audit := service.NewAuditService(auditStore)
	events := service.NewEventService(eventStore, ruleStore, traceStore, deadStore, registry, nil, audit)
	rules := service.NewRuleService(ruleStore, audit)
	query := service.NewQueryService(eventStore, traceStore, deadStore, archiveStore, auditStore)
	deadLetters := service.NewDeadLetterService(deadStore, registry, audit)
	handler := NewHandler(events, rules, query, deadLetters, service.NewAlertService(), "test").Router()
	return handler, query
}

func TestForwardRetryUsesFreshTimeoutPerAttempt(t *testing.T) {
	const eventID = "forward-timeout-retry"
	target := &delayedFirstTransport{firstDelay: 50 * time.Millisecond}
	handler, query := newForwardRetryHandler(t, target)

	rec := doReq(t, handler, http.MethodPost, "/api/v1/rules",
		`{"name":"forward-timeout-retry","priority":1,"routing_mode":"short_circuit","match":{"device_type":"motor"},"actions":[{"type":"forward","target":"http://telemetry-target.test/events","enabled":true,"timeout_ms":30,"retry_max":1,"retry_backoff_ms":0}]}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create rule: expected 201, got %d: %s", rec.Code, rec.Body.String())
	}
	var rule domain.Rule
	if err := json.Unmarshal(rec.Body.Bytes(), &rule); err != nil {
		t.Fatalf("decode created rule: %v", err)
	}
	rec = doReq(t, handler, http.MethodPost, "/api/v1/rules/"+strconv.FormatInt(rule.ID, 10)+"/publish", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("publish rule: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	rec = doReq(t, handler, http.MethodPost, "/api/v1/events",
		`{"event_id":"forward-timeout-retry","source_gateway_id":"gateway-1","device_id":"motor-1","device_type":"motor","metric":"temperature","value":72,"unit":"C","labels":{}}`)
	if rec.Code != http.StatusAccepted {
		t.Errorf("POST /api/v1/events: expected 202, got %d: %s", rec.Code, rec.Body.String())
	}
	var accepted struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &accepted); err != nil {
		t.Errorf("decode POST /api/v1/events response: %v", err)
	} else if accepted.Status != domain.EventStatusRouted {
		t.Errorf("POST /api/v1/events status: expected %q after retry, got %q", domain.EventStatusRouted, accepted.Status)
	}

	rec = doReq(t, handler, http.MethodGet, "/api/v1/events?device_id=motor-1", "")
	if rec.Code != http.StatusOK {
		t.Errorf("GET /api/v1/events: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var persisted []domain.Event
	if err := json.Unmarshal(rec.Body.Bytes(), &persisted); err != nil {
		t.Errorf("decode GET /api/v1/events response: %v", err)
	} else if len(persisted) != 1 {
		t.Errorf("GET /api/v1/events: expected one event, got %d", len(persisted))
	} else if persisted[0].EventID != eventID || persisted[0].Status != domain.EventStatusRouted {
		t.Errorf("GET /api/v1/events: expected event %q with status %q, got event %q with status %q", eventID, domain.EventStatusRouted, persisted[0].EventID, persisted[0].Status)
	}

	if got := atomic.LoadInt32(&target.requests); got != 2 {
		t.Errorf("forward target requests: expected 2, got %d", got)
	}

	traces, err := query.ListTraces(context.Background(), domain.TraceFilter{EventID: eventID})
	if err != nil {
		t.Errorf("list traces: %v", err)
	} else if len(traces) != 1 {
		t.Errorf("traces: expected one successful trace, got %d", len(traces))
	} else if traces[0].ActionStatus != domain.ActionStatusSuccess {
		t.Errorf("trace status: expected %q, got %q (%s)", domain.ActionStatusSuccess, traces[0].ActionStatus, traces[0].ErrorMessage)
	}

	dead, err := query.ListDeadLetters(context.Background(), domain.DeadLetterFilter{})
	if err != nil {
		t.Errorf("list dead letters: %v", err)
	} else {
		for _, letter := range dead {
			if letter.EventID == eventID {
				t.Errorf("dead letters: expected none for event %q, found dead letter %d", eventID, letter.ID)
			}
		}
	}
}

func TestHealthz(t *testing.T) {
	h := newTestHandler(t)
	rec := doReq(t, h, http.MethodGet, "/healthz", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["status"] != "ok" {
		t.Fatalf("expected ok, got %s", body["status"])
	}
}

func TestEventValidationErrors(t *testing.T) {
	h := newTestHandler(t)

	rec := doReq(t, h, http.MethodPost, "/api/v1/events", `{bad json`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for bad JSON, got %d", rec.Code)
	}

	rec = doReq(t, h, http.MethodPost, "/api/v1/events", `{"event_id":"e1"}`)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 for missing fields, got %d", rec.Code)
	}

	rec = doReq(t, h, http.MethodPost, "/api/v1/events",
		`{"event_id":"e2","source_gateway_id":"g","device_id":"d","device_type":"motor","metric":"temp","value":1e12,"labels":{}}`)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 for out-of-range value, got %d", rec.Code)
	}
}

func TestEventAcceptAndConflict(t *testing.T) {
	h := newTestHandler(t)
	body := `{"event_id":"e9","source_gateway_id":"g","device_id":"d","device_type":"motor","metric":"temp","value":50,"labels":{}}`
	rec := doReq(t, h, http.MethodPost, "/api/v1/events", body)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", rec.Code, rec.Body.String())
	}
	rec = doReq(t, h, http.MethodPost, "/api/v1/events", body)
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 on replay, got %d", rec.Code)
	}
}

func TestRuleLifecycleEndpoints(t *testing.T) {
	h := newTestHandler(t)
	// Create (draft).
	rec := doReq(t, h, http.MethodPost, "/api/v1/rules",
		`{"name":"r","priority":1,"routing_mode":"short_circuit","match":{"device_type":"motor"},"actions":[{"type":"archive","target":"a","enabled":true}]}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", rec.Code, rec.Body.String())
	}
	var rule domain.Rule
	if err := json.Unmarshal(rec.Body.Bytes(), &rule); err != nil {
		t.Fatal(err)
	}
	if rule.Status != domain.RuleStatusDraft {
		t.Fatalf("expected draft, got %s", rule.Status)
	}
	// Publish.
	rec = doReq(t, h, http.MethodPost, "/api/v1/rules/1/publish", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 publish, got %d: %s", rec.Code, rec.Body.String())
	}
	// Dry-run.
	rec = doReq(t, h, http.MethodPost, "/api/v1/rules/1/dry-run",
		`{"event_id":"e","device_type":"motor","metric":"temp","value":10,"labels":{}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 dry-run, got %d", rec.Code)
	}
	// Export.
	rec = doReq(t, h, http.MethodGet, "/api/v1/rules/1/export", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 export, got %d", rec.Code)
	}
	// Archive.
	rec = doReq(t, h, http.MethodPost, "/api/v1/rules/1/archive", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 archive, got %d", rec.Code)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &rule); err != nil {
		t.Fatal(err)
	}
	if rule.Status != domain.RuleStatusArchived {
		t.Fatalf("expected archived, got %s", rule.Status)
	}
}

func TestArchivesAlertsAuditEndpoints(t *testing.T) {
	h := newTestHandler(t)
	if rec := doReq(t, h, http.MethodGet, "/api/v1/archives", ""); rec.Code != http.StatusOK {
		t.Fatalf("archives: expected 200, got %d", rec.Code)
	}
	if rec := doReq(t, h, http.MethodGet, "/api/v1/alerts", ""); rec.Code != http.StatusOK {
		t.Fatalf("alerts: expected 200, got %d", rec.Code)
	}
	if rec := doReq(t, h, http.MethodGet, "/api/v1/audit", ""); rec.Code != http.StatusOK {
		t.Fatalf("audit: expected 200, got %d", rec.Code)
	}
}
