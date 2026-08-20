package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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

func TestAlertServiceRecordKeepsEventIDAndTarget(t *testing.T) {
	s := NewAlertService()
	s.Record("pager-a", []byte(`{"event_id":"ev-101","device_id":"dev-1","metric":"temp","value":91,"unit":"C"}`))
	s.Record("pager-b", []byte(`{"event_id":"ev-202","device_id":"dev-2","metric":"humidity","value":55,"unit":"%"}`))

	items := s.List(10)
	if len(items) != 2 {
		t.Fatalf("expected 2 alerts, got %d", len(items))
	}
	// Map each returned item back to its payload value so we can assert the
	// event_id and target always belong to the same record.
	byValue := map[float64]AlertItem{}
	for _, it := range items {
		byValue[it.Value] = it
	}
	if it, ok := byValue[91]; !ok || it.EventID != "ev-101" || it.Target != "pager-a" {
		t.Fatalf("alert for value 91 has wrong identity: %+v", it)
	}
	if it, ok := byValue[55]; !ok || it.EventID != "ev-202" || it.Target != "pager-b" {
		t.Fatalf("alert for value 55 has wrong identity: %+v", it)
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
