package sqlite

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"telemetry-event-router/internal/domain"
)

func TestAlertStorePersistsEventID(t *testing.T) {
	db, err := New(t.TempDir() + "/test.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	_, _, _, _, _, alertStore, _ := db.Stores()

	payload := json.RawMessage(`{"event_id":"ev-777","device_id":"dev-1","metric":"temp","value":42,"unit":"C"}`)
	a := &domain.Alert{
		EventID:   "ev-777",
		DeviceID:  "dev-1",
		Metric:    "temp",
		Value:     42,
		Unit:      "C",
		Target:    "pager",
		Payload:   payload,
		CreatedAt: time.Now().UTC(),
	}
	if err := alertStore.Create(context.Background(), a); err != nil {
		t.Fatal(err)
	}

	got, err := alertStore.List(context.Background(), domain.AlertFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 alert, got %d", len(got))
	}

	stored := got[0]
	if stored.EventID != "ev-777" {
		t.Fatalf("stored event_id=%q, want %q", stored.EventID, "ev-777")
	}
	var embedded struct {
		EventID string `json:"event_id"`
	}
	if err := json.Unmarshal(stored.Payload, &embedded); err != nil {
		t.Fatal(err)
	}
	if stored.EventID != embedded.EventID {
		t.Fatalf("stored event_id=%q disagrees with payload-embedded event_id=%q", stored.EventID, embedded.EventID)
	}
}
