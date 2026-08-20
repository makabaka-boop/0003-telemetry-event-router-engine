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

func TestWorkerLeakOnResolveStillAdvancesStatus(t *testing.T) {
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

	// Seed a retrying dead letter with an elevated retry count whose action
	// will succeed on the next attempt.
	fp := domain.FailurePayload{Type: domain.ActionTypeArchive, Target: "arch", Event: json.RawMessage(`{"event_id":"e1","device_id":"d1","metric":"temp","value":10}`)}
	raw, _ := json.Marshal(fp)
	d := &domain.DeadLetter{
		EventID:     "e1",
		RuleID:      1,
		RuleVersion: 1,
		ActionType:  domain.ActionTypeArchive,
		Payload:     raw,
		RetryCount:  5,
		Status:      domain.DeadLetterStatusRetrying,
		CreatedAt:   time.Now().UTC(),
		UpdatedAt:   time.Now().UTC(),
	}
	if err := deadStore.Create(context.Background(), d); err != nil {
		t.Fatal(err)
	}

	w := New(deadStore, reg)
	w.SetLeakOnResolve()

	if err := w.retryOne(context.Background(), *d); err != nil {
		t.Fatalf("expected successful retry to advance, got %v", err)
	}

	got, err := deadStore.GetByID(context.Background(), d.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != domain.DeadLetterStatusResolved {
		t.Fatalf("expected resolved, got %s", got.Status)
	}

	// After resolution the dead letter must no longer be counted as stuck.
	stuck, err := deadStore.CountStuckRetryingAfter(context.Background(), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if stuck != 0 {
		t.Fatalf("expected 0 stuck retrying dead letters, got %d", stuck)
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
