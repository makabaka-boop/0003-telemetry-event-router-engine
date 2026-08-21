package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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

func TestArchivesEndpointPreservesPayloadPerEvent(t *testing.T) {
	db, err := sqlite.New(t.TempDir() + "/archives.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	_, _, _, _, archiveStore, _, _ := db.Stores()

	writer := action.NewArchiveWriter(archiveStore)
	archiveDef := domain.ActionDef{Type: domain.ActionTypeArchive, Target: "telemetry-archive", Enabled: true}
	payloads := [][]byte{
		[]byte(`{"event_id":"event-001","device_id":"device-01","metric":"temp","value":21}`),
		[]byte(`{"event_id":"event-002","device_id":"device-02","metric":"temp","value":22}`),
	}
	if len(payloads[0]) != len(payloads[1]) {
		t.Fatalf("test payload lengths differ: %d and %d", len(payloads[0]), len(payloads[1]))
	}
	for _, payload := range payloads {
		if err := writer.Execute(context.Background(), archiveDef, payload); err != nil {
			t.Fatalf("archive payload: %v", err)
		}
	}

	query := service.NewQueryService(nil, nil, nil, archiveStore, nil)
	h := NewHandler(nil, nil, query, nil, nil, "test").Router()
	rec := doReq(t, h, http.MethodGet, "/api/v1/archives?target=telemetry-archive", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("archives: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var records []domain.ArchiveRecord
	if err := json.Unmarshal(rec.Body.Bytes(), &records); err != nil {
		t.Fatalf("decode archives response: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("expected 2 archive records, got %d", len(records))
	}

	wantDevices := map[string]string{
		"event-001": "device-01",
		"event-002": "device-02",
	}
	seen := make(map[string]bool, len(records))
	for _, record := range records {
		wantDevice, ok := wantDevices[record.EventID]
		if !ok {
			t.Errorf("unexpected archive record event_id %q", record.EventID)
			continue
		}
		seen[record.EventID] = true

		var payload struct {
			EventID  string `json:"event_id"`
			DeviceID string `json:"device_id"`
		}
		if err := json.Unmarshal(record.Payload, &payload); err != nil {
			t.Errorf("decode payload for record %q: %v", record.EventID, err)
			continue
		}
		if payload.EventID != record.EventID {
			t.Errorf("record event_id %q contains payload.event_id %q", record.EventID, payload.EventID)
		}
		if payload.DeviceID != wantDevice {
			t.Errorf("record event_id %q contains payload.device_id %q, want %q", record.EventID, payload.DeviceID, wantDevice)
		}
	}
	for eventID := range wantDevices {
		if !seen[eventID] {
			t.Errorf("missing archive record event_id %q", eventID)
		}
	}
}
