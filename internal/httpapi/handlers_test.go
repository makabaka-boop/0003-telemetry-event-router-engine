package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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

type recordingSuccessTransport struct {
	mu       sync.Mutex
	payloads [][]byte
}

func (t *recordingSuccessTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	payload, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	t.mu.Lock()
	t.payloads = append(t.payloads, payload)
	t.mu.Unlock()
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     "200 OK",
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(`{"status":"ok"}`)),
		Request:    req,
	}, nil
}

func (t *recordingSuccessTransport) receivedPayloads() [][]byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	payloads := make([][]byte, len(t.payloads))
	for i := range t.payloads {
		payloads[i] = append([]byte(nil), t.payloads[i]...)
	}
	return payloads
}

func newDeadlineForwardHandler(t *testing.T, transport http.RoundTripper) (http.Handler, *service.RuleService, *service.QueryService) {
	t.Helper()
	db, err := sqlite.New(t.TempDir() + "/test.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	eventStore, ruleStore, traceStore, deadStore, archiveStore, _, auditStore := db.Stores()

	forwarder := action.NewForwarder(nil, nil)
	forwarder.Client = &http.Client{Transport: transport}
	reg := action.NewRegistry(forwarder, action.NewArchiveWriter(archiveStore), nil)
	audit := service.NewAuditService(auditStore)
	events := service.NewEventService(eventStore, ruleStore, traceStore, deadStore, reg, nil, audit)
	rules := service.NewRuleService(ruleStore, audit)
	query := service.NewQueryService(eventStore, traceStore, deadStore, archiveStore, auditStore)
	deadLetters := service.NewDeadLetterService(deadStore, reg, audit)
	handler := NewHandler(events, rules, query, deadLetters, service.NewAlertService(), "test").Router()
	return handler, rules, query
}

func TestPostEventsHonorsLiveRequestDeadlineDuringForwarding(t *testing.T) {
	target := &recordingSuccessTransport{}
	h, rules, query := newDeadlineForwardHandler(t, target)
	setupCtx := context.Background()

	rule, err := rules.Create(setupCtx, service.RuleInput{
		Name:        "deadline-forward",
		Priority:    1,
		Enabled:     true,
		RoutingMode: "short_circuit",
		Match:       json.RawMessage(`{"device_type":"motor","metric":"temperature"}`),
		Actions:     json.RawMessage(`[{"type":"forward","target":"http://forward-target.test/events","enabled":true,"retry_max":0}]`),
	}, service.ChangeInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rules.Publish(setupCtx, rule.ID, service.ChangeInput{}); err != nil {
		t.Fatal(err)
	}

	const eventID = "deadline-event-1"
	body := `{"event_id":"` + eventID + `","source_gateway_id":"gw-1","device_id":"deadline-device","device_type":"motor","metric":"temperature","value":72.5,"unit":"C","labels":{}}`
	requestCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/events", bytes.NewReader([]byte(body))).WithContext(requestCtx)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Errorf("POST /api/v1/events: expected 202, got %d: %s", rec.Code, rec.Body.String())
	}
	var response map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Errorf("decode POST response: %v", err)
	} else {
		if response["event_id"] != eventID {
			t.Errorf("POST response event_id: expected %q, got %q", eventID, response["event_id"])
		}
		if response["status"] != domain.EventStatusRouted {
			t.Errorf("POST response status: expected %q, got %q", domain.EventStatusRouted, response["status"])
		}
	}
	if err := requestCtx.Err(); err != nil {
		t.Errorf("client deadline was exhausted before routing completed: %v", err)
	}

	events, err := query.ListEvents(context.Background(), domain.EventFilter{DeviceID: "deadline-device"})
	if err != nil {
		t.Errorf("query saved event: %v", err)
	} else if len(events) != 1 {
		t.Errorf("saved events: expected 1, got %d", len(events))
	} else {
		if events[0].EventID != eventID {
			t.Errorf("saved event_id: expected %q, got %q", eventID, events[0].EventID)
		}
		if events[0].Status != domain.EventStatusRouted {
			t.Errorf("saved event status: expected %q, got %q", domain.EventStatusRouted, events[0].Status)
		}
	}

	payloads := target.receivedPayloads()
	if len(payloads) != 1 {
		t.Errorf("forward target receipts: expected exactly 1, got %d", len(payloads))
	} else {
		var forwarded domain.Event
		if err := json.Unmarshal(payloads[0], &forwarded); err != nil {
			t.Errorf("decode forwarded event: %v", err)
		} else if forwarded.EventID != eventID {
			t.Errorf("forwarded event_id: expected %q, got %q", eventID, forwarded.EventID)
		}
	}

	traces, err := query.ListTraces(context.Background(), domain.TraceFilter{EventID: eventID})
	if err != nil {
		t.Errorf("query action traces: %v", err)
	} else if len(traces) != 1 {
		t.Errorf("action traces: expected 1, got %d", len(traces))
	} else {
		if traces[0].ActionStatus != domain.ActionStatusSuccess {
			t.Errorf("action trace status: expected %q, got %q (error=%q)", domain.ActionStatusSuccess, traces[0].ActionStatus, traces[0].ErrorMessage)
		}
		if traces[0].ErrorMessage != "" {
			t.Errorf("successful action trace error: expected empty, got %q", traces[0].ErrorMessage)
		}
	}

	deadLetters, err := query.ListDeadLetters(context.Background(), domain.DeadLetterFilter{})
	if err != nil {
		t.Errorf("query dead letters: %v", err)
	} else if len(deadLetters) != 0 {
		t.Errorf("dead letters for successful delivery: expected 0, got %d (event_id=%q, reason=%q)", len(deadLetters), deadLetters[0].EventID, deadLetters[0].FailureReason)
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
