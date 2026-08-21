package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"telemetry-event-router/internal/action"
	"telemetry-event-router/internal/domain"
	"telemetry-event-router/internal/store/sqlite"
)

func newTestEnv(t *testing.T) (context.Context, *EventService, *RuleService, *QueryService, *DeadLetterService, *action.AlertDeduper, *sqlite.DB) {
	t.Helper()
	db, err := sqlite.New(t.TempDir() + "/test.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	eventStore, ruleStore, traceStore, deadStore, archiveStore, alertStore, auditStore := db.Stores()

	reg, alerter := newTestRegistry(archiveStore, alertStore)
	audit := NewAuditService(auditStore)
	ctx := context.Background()
	return ctx,
		NewEventService(eventStore, ruleStore, traceStore, deadStore, reg, nil, audit),
		NewRuleService(ruleStore, audit),
		NewQueryService(eventStore, traceStore, deadStore, archiveStore, auditStore),
		NewDeadLetterService(deadStore, reg, audit),
		alerter, db
}

func newTestRegistry(archiveStore domain.ArchiveRepository, _ domain.AlertRepository) (*action.Registry, *action.AlertDeduper) {
	archiver := action.NewArchiveWriter(archiveStore)
	alerter := action.NewAlerter(action.AlertPolicy{DeadBand: time.Hour, RepeatWindow: time.Hour})
	forwarder := action.NewForwarder(nil, nil)
	return action.NewRegistry(forwarder, archiver, alerter), alerter
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func acceptInput(eventID, deviceType, metric string, value float64) AcceptInput {
	return AcceptInput{
		EventID:         eventID,
		SourceGatewayID: "gw-1",
		DeviceID:        "dev-1",
		DeviceType:      deviceType,
		Metric:          metric,
		Value:           value,
		Unit:            "C",
		Labels:          map[string]string{},
	}
}

func TestIdempotentReplay(t *testing.T) {
	ctx, ev, _, _, _, _, _ := newTestEnv(t)
	status, err := ev.Accept(ctx, acceptInput("ev-1", "motor", "temp", 90))
	if err != nil {
		t.Fatal(err)
	}
	if status != domain.EventStatusRouted {
		t.Fatalf("expected routed, got %s", status)
	}
	_, err = ev.Accept(ctx, acceptInput("ev-1", "motor", "temp", 90))
	if err != domain.ErrConflict {
		t.Fatalf("expected conflict, got %v", err)
	}
}

func TestActionFailureCreatesDeadLetter(t *testing.T) {
	ctx, ev, rules, query, dead, alert, _ := newTestEnv(t)

	r, err := rules.Create(ctx, RuleInput{
		Name:        "high-temp-alert",
		Priority:    1,
		Enabled:     true,
		RoutingMode: "short_circuit",
		Match:       json.RawMessage(`{"metric":"temp","min_value":80}`),
		Actions:     json.RawMessage(`[{"type":"alert","target":"pager","enabled":true,"retry_max":2}]`),
	}, ChangeInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rules.Publish(ctx, r.ID, ChangeInput{}); err != nil {
		t.Fatal(err)
	}
	alert.SetFailure("pager", true)

	if _, err := ev.Accept(ctx, acceptInput("ev-2", "motor", "temp", 95)); err != nil {
		t.Fatal(err)
	}

	dls, err := query.ListDeadLetters(ctx, domain.DeadLetterFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(dls) != 1 {
		t.Fatalf("expected 1 dead letter, got %d", len(dls))
	}

	traces, err := query.ListTraces(ctx, domain.TraceFilter{EventID: "ev-2"})
	if err != nil {
		t.Fatal(err)
	}
	if len(traces) != 1 {
		t.Fatalf("expected 1 trace, got %d", len(traces))
	}
	if traces[0].ActionStatus != domain.ActionStatusFailed {
		t.Fatalf("expected failed status, got %s", traces[0].ActionStatus)
	}

	alert.SetFailure("pager", false)
	replayed, err := dead.Replay(ctx, dls[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if replayed.Status != domain.DeadLetterStatusResolved {
		t.Fatalf("expected resolved, got %s", replayed.Status)
	}
}

func TestRuleVersionRetention(t *testing.T) {
	ctx, _, rules, _, _, _, _ := newTestEnv(t)
	r, err := rules.Create(ctx, RuleInput{
		Name:        "r1",
		Priority:    1,
		Enabled:     true,
		RoutingMode: "continue",
		Match:       json.RawMessage(`{"device_type":"motor"}`),
		Actions:     json.RawMessage(`[{"type":"archive","target":"db","enabled":true}]`),
	}, ChangeInput{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = rules.Update(ctx, r.ID, RuleInput{
		Name:        "r1-v2",
		Priority:    2,
		Enabled:     true,
		RoutingMode: "continue",
		Match:       json.RawMessage(`{"device_type":"motor"}`),
		Actions:     json.RawMessage(`[{"type":"archive","target":"db","enabled":true}]`),
	}, ChangeInput{ChangeReason: "rename"})
	if err != nil {
		t.Fatal(err)
	}
	hist, err := rules.History(ctx, r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(hist) != 2 {
		t.Fatalf("expected 2 history entries, got %d", len(hist))
	}
	if hist[0].Version != 1 || hist[1].Version != 2 {
		t.Fatalf("expected versions 1 and 2, got %d and %d", hist[0].Version, hist[1].Version)
	}
}

func TestForwardActionSuccess(t *testing.T) {
	ctx, ev, rules, query, _, _, _ := newTestEnv(t)

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	r, err := rules.Create(ctx, RuleInput{
		Name:        "forward-rule",
		Priority:    1,
		Enabled:     true,
		RoutingMode: "short_circuit",
		Match:       json.RawMessage(`{"device_type":"motor"}`),
		Actions:     json.RawMessage(`[{"type":"forward","target":"` + target.URL + `","enabled":true,"retry_max":0}]`),
	}, ChangeInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rules.Publish(ctx, r.ID, ChangeInput{}); err != nil {
		t.Fatal(err)
	}
	if _, err := ev.Accept(ctx, acceptInput("ev-3", "motor", "temp", 70)); err != nil {
		t.Fatal(err)
	}
	traces, err := query.ListTraces(ctx, domain.TraceFilter{EventID: "ev-3"})
	if err != nil {
		t.Fatal(err)
	}
	if len(traces) != 1 || traces[0].ActionStatus != domain.ActionStatusSuccess {
		t.Fatalf("expected 1 successful trace, got %d traces status=%s", len(traces), traceStatus(traces))
	}
}

func TestForwardRetryGetsFreshAttemptTimeout(t *testing.T) {
	ctx := context.Background()
	var calls atomic.Int32
	forwarder := action.NewForwarder(nil, nil)
	forwarder.Client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		select {
		case <-req.Context().Done():
			return nil, req.Context().Err()
		default:
		}

		if attempt := calls.Add(1); attempt == 1 {
			<-req.Context().Done()
			return nil, req.Context().Err()
		}
		return &http.Response{
			StatusCode: http.StatusNoContent,
			Status:     "204 No Content",
			Header:     make(http.Header),
			Body:       http.NoBody,
			Request:    req,
		}, nil
	})}

	db, err := sqlite.New(t.TempDir() + "/test.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	eventStore, ruleStore, traceStore, deadStore, archiveStore, _, auditStore := db.Stores()
	reg := action.NewRegistry(forwarder, action.NewArchiveWriter(archiveStore), nil)
	audit := NewAuditService(auditStore)
	events := NewEventService(eventStore, ruleStore, traceStore, deadStore, reg, nil, audit)
	rules := NewRuleService(ruleStore, audit)
	query := NewQueryService(eventStore, traceStore, deadStore, archiveStore, auditStore)

	target := "http://motor-target.test/telemetry"
	rule, err := rules.Create(ctx, RuleInput{
		Name:        "motor-forward-with-retry",
		Priority:    1,
		Enabled:     true,
		RoutingMode: domain.RoutingModeShortCircuit,
		Match:       json.RawMessage(`{"device_type":"motor"}`),
		Actions: json.RawMessage(`[{"type":"forward","target":"` + target +
			`","enabled":true,"retry_max":1,"retry_backoff_ms":1,"timeout_ms":20}]`),
	}, ChangeInput{})
	if err != nil {
		t.Fatal(err)
	}
	published, err := rules.Publish(ctx, rule.ID, ChangeInput{})
	if err != nil {
		t.Fatal(err)
	}
	if published.Status != domain.RuleStatusActive {
		t.Fatalf("expected published rule to be active, got %s", published.Status)
	}

	status, err := events.Accept(ctx, acceptInput("ev-forward-timeout-retry", "motor", "rpm", 2400))
	if err != nil {
		t.Fatalf("accept event: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Errorf("target received %d requests, want 2", got)
	}
	if status != domain.EventStatusRouted {
		t.Errorf("event status = %s, want %s", status, domain.EventStatusRouted)
	}

	traces, err := query.ListTraces(ctx, domain.TraceFilter{EventID: "ev-forward-timeout-retry"})
	if err != nil {
		t.Fatalf("list traces: %v", err)
	}
	if len(traces) != 1 {
		t.Errorf("trace count = %d, want 1", len(traces))
	} else {
		if traces[0].ActionStatus != domain.ActionStatusSuccess {
			t.Errorf("trace status = %s, want %s", traces[0].ActionStatus, domain.ActionStatusSuccess)
		}
		if traces[0].ErrorMessage != "" {
			t.Errorf("trace error = %q, want empty", traces[0].ErrorMessage)
		}
	}

	deadLetters, err := query.ListDeadLetters(ctx, domain.DeadLetterFilter{})
	if err != nil {
		t.Fatalf("list dead letters: %v", err)
	}
	if len(deadLetters) != 0 {
		t.Errorf("dead letter count = %d, want 0", len(deadLetters))
	}

	persisted, err := query.ListEvents(ctx, domain.EventFilter{DeviceID: "dev-1"})
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	if len(persisted) != 1 {
		t.Errorf("event count = %d, want 1", len(persisted))
	} else if persisted[0].Status != domain.EventStatusRouted {
		t.Errorf("persisted event status = %s, want %s", persisted[0].Status, domain.EventStatusRouted)
	}
}

func traceStatus(ts []domain.Trace) string {
	if len(ts) == 0 {
		return "none"
	}
	return ts[0].ActionStatus
}

func TestArchivePersists(t *testing.T) {
	ctx, ev, rules, query, _, _, _ := newTestEnv(t)

	r, err := rules.Create(ctx, RuleInput{
		Name:        "archive-rule",
		Priority:    1,
		Enabled:     true,
		RoutingMode: "short_circuit",
		Match:       json.RawMessage(`{"device_type":"motor"}`),
		Actions:     json.RawMessage(`[{"type":"archive","target":"motor-arch","enabled":true}]`),
	}, ChangeInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rules.Publish(ctx, r.ID, ChangeInput{}); err != nil {
		t.Fatal(err)
	}
	if _, err := ev.Accept(ctx, acceptInput("ev-4", "motor", "temp", 60)); err != nil {
		t.Fatal(err)
	}
	recs, err := query.ListArchives(ctx, domain.ArchiveFilter{EventID: "ev-4"})
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 {
		t.Fatalf("expected 1 archive record, got %d", len(recs))
	}
	if recs[0].Target != "motor-arch" {
		t.Fatalf("expected target motor-arch, got %s", recs[0].Target)
	}
}

func TestEventReplayAndReroute(t *testing.T) {
	ctx, ev, rules, query, _, _, _ := newTestEnv(t)

	r, err := rules.Create(ctx, RuleInput{
		Name:        "replay-rule",
		Priority:    1,
		Enabled:     true,
		RoutingMode: "short_circuit",
		Match:       json.RawMessage(`{"device_type":"motor"}`),
		Actions:     json.RawMessage(`[{"type":"archive","target":"r-arch","enabled":true}]`),
	}, ChangeInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rules.Publish(ctx, r.ID, ChangeInput{}); err != nil {
		t.Fatal(err)
	}
	if _, err := ev.Accept(ctx, acceptInput("ev-5", "motor", "temp", 60)); err != nil {
		t.Fatal(err)
	}
	// Find the event id from the query.
	events, err := query.ListEvents(ctx, domain.EventFilter{DeviceID: "dev-1"})
	if err != nil || len(events) != 1 {
		t.Fatalf("expected 1 event, got %d err=%v", len(events), err)
	}
	if _, err := ev.Replay(ctx, events[0].ID); err != nil {
		t.Fatal(err)
	}
	if _, err := ev.Reroute(ctx, events[0].ID); err != nil {
		t.Fatal(err)
	}
}

func TestAuditRecorded(t *testing.T) {
	ctx, _, rules, query, _, _, _ := newTestEnv(t)
	if _, err := rules.Create(ctx, RuleInput{
		Name:        "audit-rule",
		Priority:    1,
		RoutingMode: "short_circuit",
		Match:       json.RawMessage(`{"device_type":"motor"}`),
		Actions:     json.RawMessage(`[{"type":"archive","target":"a","enabled":true}]`),
	}, ChangeInput{ChangedBy: "alice"}); err != nil {
		t.Fatal(err)
	}
	entries, err := query.ListAudit(ctx, domain.AuditFilter{EntityType: "rule"})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected 1 audit entry, got %d", len(entries))
	}
	if entries[0].Actor != "alice" {
		t.Fatalf("expected actor alice, got %s", entries[0].Actor)
	}
}
