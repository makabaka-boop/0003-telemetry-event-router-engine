package worker

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"telemetry-event-router/internal/action"
	"telemetry-event-router/internal/domain"
	"telemetry-event-router/internal/store/sqlite"
)

func TestWorkerSuppressedDeadLetterNotResolved(t *testing.T) {
	db, err := sqlite.New(t.TempDir() + "/test.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	_, _, _, deadStore, archiveStore, _, _ := db.Stores()

	archiver := action.NewArchiveWriter(archiveStore)
	alerter := action.NewAlerter(action.AlertPolicy{
		DeadBand:      time.Hour,
		RepeatWindow:  time.Hour,
		RaiseMetric:   "temp",
		RaiseOperator: ">=",
		RaiseValue:    80,
	})
	forwarder := action.NewForwarder(nil, nil)
	reg := action.NewRegistry(forwarder, archiver, alerter)

	payload := json.RawMessage(`{"event_id":"e1","device_id":"d1","metric":"temp","value":90}`)
	def := domain.ActionDef{Type: domain.ActionTypeAlert, Target: "pager"}
	// Warm the deduper for this target: a subsequent alert of the same target
	// is repeat-suppressed within the repeat window.
	if err := alerter.Execute(context.Background(), def, payload); err != nil {
		t.Fatalf("warm-up alert should be accepted: %v", err)
	}

	fp := domain.FailurePayload{Type: domain.ActionTypeAlert, Target: "pager", EventID: "e1", Event: payload}
	raw, _ := json.Marshal(fp)
	d := &domain.DeadLetter{
		EventID:     "e1",
		RuleID:      1,
		RuleVersion: 1,
		ActionType:  domain.ActionTypeAlert,
		Payload:     raw,
		RetryCount:  0,
		Status:      domain.DeadLetterStatusOpen,
		CreatedAt:   time.Now().UTC(),
		UpdatedAt:   time.Now().UTC(),
	}
	if err := deadStore.Create(context.Background(), d); err != nil {
		t.Fatal(err)
	}

	w := New(deadStore, reg)
	if err := w.retryOne(context.Background(), *d); err != nil {
		t.Fatal(err)
	}

	got, err := deadStore.GetByID(context.Background(), d.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status == domain.DeadLetterStatusResolved {
		t.Fatalf("suppressed dead letter must not be resolved")
	}
	if got.RetryCount == 0 {
		t.Fatalf("suppressed dead letter should advance retry count, got %d", got.RetryCount)
	}
}

func TestWorkerResolvesDeadLetter(t *testing.T) {
	db, err := sqlite.New(t.TempDir() + "/test.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	_, _, _, deadStore, archiveStore, _, _ := db.Stores()

	archiver := action.NewArchiveWriter(archiveStore)
	alerter := action.NewAlerter(action.AlertPolicy{DeadBand: time.Hour, RepeatWindow: time.Hour})
	forwarder := action.NewForwarder(nil, nil)
	reg := action.NewRegistry(forwarder, archiver, alerter)

	// Seed a dead letter for an archive action that will succeed on retry.
	fp := domain.FailurePayload{Type: domain.ActionTypeArchive, Target: "arch", Event: json.RawMessage(`{"event_id":"e1","device_id":"d1","metric":"temp","value":10}`)}
	raw, _ := json.Marshal(fp)
	d := &domain.DeadLetter{
		EventID:     "e1",
		RuleID:      1,
		RuleVersion: 1,
		ActionType:  domain.ActionTypeArchive,
		Payload:     raw,
		RetryCount:  0,
		Status:      domain.DeadLetterStatusOpen,
		CreatedAt:   time.Now().UTC(),
		UpdatedAt:   time.Now().UTC(),
	}
	if err := deadStore.Create(context.Background(), d); err != nil {
		t.Fatal(err)
	}

	w := New(deadStore, reg)
	if err := w.retryOne(context.Background(), *d); err != nil {
		t.Fatal(err)
	}

	got, err := deadStore.GetByID(context.Background(), d.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != domain.DeadLetterStatusResolved {
		t.Fatalf("expected resolved, got %s", got.Status)
	}
}
