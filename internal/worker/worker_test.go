package worker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"telemetry-event-router/internal/action"
	"telemetry-event-router/internal/domain"
	"telemetry-event-router/internal/service"
	"telemetry-event-router/internal/store/sqlite"
)

type scriptedExecutor struct {
	remainingFailures int
	err               error
	delegate          action.Executor
	calls             int
	successes         int
}

func (e *scriptedExecutor) Execute(ctx context.Context, def domain.ActionDef, payload []byte) error {
	e.calls++
	if e.remainingFailures > 0 {
		e.remainingFailures--
		return e.err
	}
	if e.delegate != nil {
		if err := e.delegate.Execute(ctx, def, payload); err != nil {
			return err
		}
	}
	e.successes++
	return nil
}

func seedAsyncRule(t *testing.T, rules domain.RuleRepository, actionType, target string) {
	t.Helper()
	now := time.Now().UTC()
	r := &domain.Rule{
		Name:        "async-retry-rule",
		Priority:    1,
		Enabled:     true,
		RoutingMode: domain.RoutingModeShortCircuit,
		Match:       json.RawMessage(`{"device_type":"motor"}`),
		Actions:     json.RawMessage(`[{"type":"` + actionType + `","target":"` + target + `","enabled":true,"retry_max":0}]`),
		Version:     1,
		Status:      domain.RuleStatusActive,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if err := rules.Create(context.Background(), r); err != nil {
		t.Fatal(err)
	}
}

func dueDeadLetter(t *testing.T, repo domain.DeadLetterRepository, id int64) *domain.DeadLetter {
	t.Helper()
	d, err := repo.GetByID(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if d.NextRetryAt == nil || d.Status != domain.DeadLetterStatusRetrying {
		t.Fatalf("expected retrying dead letter with next_retry_at, got status=%s next=%v", d.Status, d.NextRetryAt)
	}
	due := time.Now().UTC().Add(-time.Second)
	if err := repo.UpdateAttempt(context.Background(), d.ID, d.RetryCount, &due, d.Status); err != nil {
		t.Fatal(err)
	}
	d.NextRetryAt = &due
	return d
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

func TestWorkerAsyncRetryPersistsState(t *testing.T) {
	t.Run("archive recovery resolves and is not repeated", testAsyncArchiveRecovery)
	t.Run("forward recovery resolves and is not repeated", testAsyncForwardRecovery)
	t.Run("failed retry advances the persisted attempt", testAsyncFailedRetry)
}

func testAsyncArchiveRecovery(t *testing.T) {
	db, err := sqlite.New(t.TempDir() + "/test.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	events, rules, traces, deadStore, archiveStore, _, auditStore := db.Stores()

	firstErr := errors.New("archive unavailable")
	archive := &scriptedExecutor{remainingFailures: 1, err: firstErr, delegate: action.NewArchiveWriter(archiveStore)}
	reg := action.NewRegistry(nil, archive, nil)
	w := New(deadStore, reg)
	evService := service.NewEventService(events, rules, traces, deadStore, reg, w, service.NewAuditService(auditStore))
	seedAsyncRule(t, rules, domain.ActionTypeArchive, "archive-target")
	status, err := evService.Accept(context.Background(), service.AcceptInput{
		EventID:         "async-archive-1",
		SourceGatewayID: "gw-1",
		DeviceID:        "dev-1",
		DeviceType:      "motor",
		Metric:          "temp",
		Value:           80,
		Unit:            "C",
		Labels:          map[string]string{},
	})
	if err != nil || status != domain.EventStatusRouted {
		t.Fatalf("expected routed event with async dead letter, status=%s err=%v", status, err)
	}
	e, err := events.GetByEventID(context.Background(), "async-archive-1")
	if err != nil {
		t.Fatal(err)
	}
	tracesForEvent, err := traces.List(context.Background(), domain.TraceFilter{EventID: e.EventID})
	if err != nil {
		t.Fatal(err)
	}
	if len(tracesForEvent) != 1 || tracesForEvent[0].ActionStatus != domain.ActionStatusFailed {
		t.Fatalf("expected failed initial archive trace, got %+v", tracesForEvent)
	}
	if tracesForEvent[0].ActionType != domain.ActionTypeArchive || !strings.Contains(tracesForEvent[0].ErrorMessage, firstErr.Error()) {
		t.Fatalf("expected archive failure %q in initial trace, got %+v", firstErr, tracesForEvent[0])
	}
	due := dueDeadLetter(t, deadStore, 1)

	w.tick(context.Background())

	got, err := deadStore.GetByID(context.Background(), due.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != domain.DeadLetterStatusResolved {
		t.Errorf("expected archive retry to resolve dead letter, got %s", got.Status)
	}
	eventAfter, err := events.GetByEventID(context.Background(), e.EventID)
	if err != nil {
		t.Fatal(err)
	}
	if eventAfter.Status != domain.EventStatusRouted {
		t.Fatalf("expected routed event to remain queryable after retry, got %s", eventAfter.Status)
	}
	records, err := archiveStore.List(context.Background(), domain.ArchiveFilter{EventID: e.EventID})
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 {
		t.Fatalf("expected one archive record after successful retry, got %d", len(records))
	}
	if archive.calls != 2 || archive.successes != 1 {
		t.Fatalf("expected one failed archive attempt and one successful retry, calls=%d successes=%d", archive.calls, archive.successes)
	}

	w.tick(context.Background())
	records, err = archiveStore.List(context.Background(), domain.ArchiveFilter{EventID: e.EventID})
	if err != nil {
		t.Fatal(err)
	}
	if archive.calls != 2 || len(records) != 1 {
		t.Errorf("resolved archive dead letter was retried again: calls=%d archive_records=%d", archive.calls, len(records))
	}
}

func testAsyncForwardRecovery(t *testing.T) {
	db, err := sqlite.New(t.TempDir() + "/test.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	events, rules, traces, deadStore, _, _, auditStore := db.Stores()

	forwardErr := errors.New("forward target unavailable")
	forward := &scriptedExecutor{remainingFailures: 1, err: forwardErr}
	reg := action.NewRegistry(forward, nil, nil)
	w := New(deadStore, reg)
	evService := service.NewEventService(events, rules, traces, deadStore, reg, w, service.NewAuditService(auditStore))
	seedAsyncRule(t, rules, domain.ActionTypeForward, "http://forward.invalid")
	status, err := evService.Accept(context.Background(), service.AcceptInput{
		EventID:         "async-forward-1",
		SourceGatewayID: "gw-1",
		DeviceID:        "dev-1",
		DeviceType:      "motor",
		Metric:          "temp",
		Value:           80,
		Unit:            "C",
		Labels:          map[string]string{},
	})
	if err != nil || status != domain.EventStatusRouted {
		t.Fatalf("expected routed event with async dead letter, status=%s err=%v", status, err)
	}
	e, err := events.GetByEventID(context.Background(), "async-forward-1")
	if err != nil {
		t.Fatal(err)
	}
	tracesForEvent, err := traces.List(context.Background(), domain.TraceFilter{EventID: e.EventID})
	if err != nil {
		t.Fatal(err)
	}
	if len(tracesForEvent) != 1 || tracesForEvent[0].ActionStatus != domain.ActionStatusFailed {
		t.Fatalf("expected failed initial forward trace, got %+v", tracesForEvent)
	}
	if tracesForEvent[0].ActionType != domain.ActionTypeForward || !strings.Contains(tracesForEvent[0].ErrorMessage, forwardErr.Error()) {
		t.Fatalf("expected forward failure %q in initial trace, got %+v", forwardErr, tracesForEvent[0])
	}
	due := dueDeadLetter(t, deadStore, 1)

	w.tick(context.Background())

	got, err := deadStore.GetByID(context.Background(), due.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != domain.DeadLetterStatusResolved {
		t.Errorf("expected forward retry to resolve dead letter, got %s", got.Status)
	}
	eventAfter, err := events.GetByEventID(context.Background(), e.EventID)
	if err != nil {
		t.Fatal(err)
	}
	if eventAfter.Status != domain.EventStatusRouted {
		t.Errorf("expected routed event to remain queryable after forward retry, got %s", eventAfter.Status)
	}
	if forward.calls != 2 || forward.successes != 1 {
		t.Fatalf("expected one failed forward attempt and one successful retry, calls=%d successes=%d", forward.calls, forward.successes)
	}

	w.tick(context.Background())
	if forward.calls != 2 {
		t.Errorf("resolved forward dead letter was retried again: calls=%d", forward.calls)
	}
}

func testAsyncFailedRetry(t *testing.T) {
	db, err := sqlite.New(t.TempDir() + "/test.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	events, rules, traces, deadStore, _, _, auditStore := db.Stores()

	forwardErr := errors.New("forward target unavailable")
	forward := &scriptedExecutor{remainingFailures: 2, err: forwardErr}
	reg := action.NewRegistry(forward, nil, nil)
	w := New(deadStore, reg)
	evService := service.NewEventService(events, rules, traces, deadStore, reg, w, service.NewAuditService(auditStore))
	seedAsyncRule(t, rules, domain.ActionTypeForward, "http://forward.invalid")
	status, err := evService.Accept(context.Background(), service.AcceptInput{
		EventID:         "async-forward-failure-1",
		SourceGatewayID: "gw-1",
		DeviceID:        "dev-1",
		DeviceType:      "motor",
		Metric:          "temp",
		Value:           80,
		Unit:            "C",
		Labels:          map[string]string{},
	})
	if err != nil || status != domain.EventStatusRouted {
		t.Fatalf("expected routed event with async dead letter, status=%s err=%v", status, err)
	}
	due := dueDeadLetter(t, deadStore, 1)
	before := due.RetryCount

	w.tick(context.Background())

	got, err := deadStore.GetByID(context.Background(), due.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != domain.DeadLetterStatusRetrying {
		t.Errorf("expected failed forward retry to remain retrying, got %s", got.Status)
	}
	if got.RetryCount != before+1 {
		t.Errorf("expected retry_count %d after failed retry, got %d", before+1, got.RetryCount)
	}
	if got.NextRetryAt == nil || !got.NextRetryAt.After(time.Now()) {
		t.Errorf("expected a future next_retry_at after failed retry, got %v", got.NextRetryAt)
	}
	if forward.calls != 2 || forward.successes != 0 {
		t.Fatalf("expected initial failure and one failed worker retry, calls=%d successes=%d", forward.calls, forward.successes)
	}

	w.tick(context.Background())
	if forward.calls != 2 {
		t.Errorf("failed retry was immediately processed again before its next retry time: calls=%d", forward.calls)
	}
}
