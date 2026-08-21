package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"telemetry-event-router/internal/action"
	"telemetry-event-router/internal/domain"
	"telemetry-event-router/internal/store/sqlite"
)

func TestAlertDeduplicationIsScopedByDeviceAndTarget(t *testing.T) {
	t.Run("deduper accepts unrelated device and target", func(t *testing.T) {
		alerter := action.NewAlerter(action.AlertPolicy{
			RepeatWindow:  time.Hour,
			RaiseMetric:   "temp",
			RaiseOperator: ">=",
			RaiseValue:    80,
		})

		pagerD01Key := action.AlertStateKey("pager", "d-01")
		pagerD02Key := action.AlertStateKey("pager", "d-02")
		emailD01Key := action.AlertStateKey("email", "d-01")
		if pagerD01Key == "" || pagerD02Key == "" {
			t.Errorf("alert state keys must be persisted as non-empty values")
		}
		if pagerD01Key == pagerD02Key {
			t.Errorf("alert state keys do not distinguish devices: d-01=%q d-02=%q", pagerD01Key, pagerD02Key)
		}
		if pagerD01Key == emailD01Key {
			t.Errorf("alert state keys do not distinguish targets: pager=%q email=%q", pagerD01Key, emailD01Key)
		}

		var accepted []action.AlertAcceptance
		alerter.SetOnAcceptWithState(func(item action.AlertAcceptance) {
			accepted = append(accepted, item)
		})

		first := []byte(`{"event_id":"ev-01","device_id":"d-01","metric":"temp","value":95}`)
		if err := alerter.Execute(context.Background(), domain.ActionDef{Type: domain.ActionTypeAlert, Target: "pager"}, first); err != nil {
			t.Fatalf("first alert was not accepted: %v", err)
		}
		if len(accepted) != 1 || accepted[0].Target != "pager" || accepted[0].StateKey != pagerD01Key {
			t.Fatalf("first accept callback = %+v, want pager with state key %q", accepted, pagerD01Key)
		}

		second := []byte(`{"event_id":"ev-02","device_id":"d-02","metric":"temp","value":95}`)
		err := alerter.Execute(context.Background(), domain.ActionDef{Type: domain.ActionTypeAlert, Target: "email"}, second)
		if err != nil {
			var suppressed *action.SuppressedError
			if !errors.As(err, &suppressed) {
				t.Fatalf("second alert returned unexpected error type %T: %v", err, err)
			}
			if suppressed.Target != "email" || suppressed.State != "repeat" {
				t.Errorf("suppression details: target=%q state=%q, want target=email state=repeat", suppressed.Target, suppressed.State)
			}
			t.Errorf("second alert returned SuppressedError for a different device and target: %v", err)
		}
		if len(accepted) != 2 {
			t.Errorf("accept callback count = %d, want 2", len(accepted))
		} else {
			wantStateKey := action.AlertStateKey("email", "d-02")
			if accepted[1].Target != "email" || accepted[1].StateKey != wantStateKey {
				t.Errorf("second accept callback = %+v, want email with state key %q", accepted[1], wantStateKey)
			}
		}
	})

	t.Run("event routing persists every device and target", func(t *testing.T) {
		ctx := context.Background()
		db, err := sqlite.New(t.TempDir() + "/alerts.db")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })

		eventStore, ruleStore, traceStore, deadStore, archiveStore, alertStore, auditStore := db.Stores()
		alerter := action.NewAlerter(action.AlertPolicy{
			RepeatWindow:  time.Hour,
			RaiseMetric:   "temp",
			RaiseOperator: ">=",
			RaiseValue:    80,
		})
		alertCenter := NewAlertService()
		var callbackItems []action.AlertAcceptance
		var callbackErr error
		alerter.SetOnAcceptWithState(func(accepted action.AlertAcceptance) {
			callbackItems = append(callbackItems, accepted)
			alertCenter.Record(accepted.Target, accepted.Payload)

			var ev domain.Event
			if err := json.Unmarshal(accepted.Payload, &ev); err != nil {
				callbackErr = err
				return
			}
			if err := alertStore.Create(ctx, &domain.Alert{
				EventID:   ev.EventID,
				DeviceID:  ev.DeviceID,
				Metric:    ev.Metric,
				Value:     ev.Value,
				Unit:      ev.Unit,
				Target:    accepted.Target,
				StateKey:  accepted.StateKey,
				Payload:   accepted.Payload,
				CreatedAt: time.Now().UTC(),
			}); err != nil {
				callbackErr = err
			}
		})

		registry := action.NewRegistry(
			action.NewForwarder(nil, nil),
			action.NewArchiveWriter(archiveStore),
			alerter,
		)
		audit := NewAuditService(auditStore)
		events := NewEventService(eventStore, ruleStore, traceStore, deadStore, registry, nil, audit)
		rules := NewRuleService(ruleStore, audit)
		query := NewQueryService(eventStore, traceStore, deadStore, archiveStore, auditStore)

		rule, err := rules.Create(ctx, RuleInput{
			Name:        "high-temperature-alerts",
			Priority:    1,
			Enabled:     true,
			RoutingMode: domain.RoutingModeShortCircuit,
			Match:       json.RawMessage(`{"metric":"temp","min_value":80}`),
			Actions: json.RawMessage(`[
				{"type":"alert","target":"pager","enabled":true,"retry_max":0},
				{"type":"alert","target":"email","enabled":true,"retry_max":0}
			]`),
		}, ChangeInput{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rules.Publish(ctx, rule.ID, ChangeInput{}); err != nil {
			t.Fatal(err)
		}

		inputs := []AcceptInput{alertTestInput("ev-01", "d-01"), alertTestInput("ev-02", "d-02")}
		for i, input := range inputs {
			status, err := events.Accept(ctx, input)
			if err != nil {
				t.Errorf("accept %s returned error: %v", input.EventID, err)
				continue
			}
			if status != domain.EventStatusRouted {
				t.Errorf("event %s status = %q, want %q", input.EventID, status, domain.EventStatusRouted)
			}
			if i == 0 {
				assertAlertCenterRoutes(t, alertCenter.List(10), []string{"d-01/pager", "d-01/email"})
			}
		}

		if callbackErr != nil {
			t.Errorf("alert persistence callback failed: %v", callbackErr)
		}
		if len(callbackItems) != 4 {
			t.Errorf("alert persistence callback count = %d, want 4", len(callbackItems))
		}
		assertAlertCenterRoutes(t, alertCenter.List(10), []string{
			"d-01/pager", "d-01/email", "d-02/pager", "d-02/email",
		})

		for _, eventID := range []string{"ev-01", "ev-02"} {
			traces, err := query.ListTraces(ctx, domain.TraceFilter{EventID: eventID})
			if err != nil {
				t.Errorf("list traces for %s: %v", eventID, err)
				continue
			}
			if len(traces) != 2 {
				t.Errorf("trace count for %s = %d, want 2", eventID, len(traces))
			}
			for _, trace := range traces {
				if trace.ActionType != domain.ActionTypeAlert {
					t.Errorf("trace %d action type = %q, want alert", trace.ID, trace.ActionType)
				}
				if trace.ActionStatus != domain.ActionStatusSuccess || trace.ErrorMessage != "" {
					t.Errorf("trace %d for %s: status=%q error=%q, want success with no error", trace.ID, eventID, trace.ActionStatus, trace.ErrorMessage)
				}
			}
		}

		deadLetters, err := query.ListDeadLetters(ctx, domain.DeadLetterFilter{})
		if err != nil {
			t.Fatal(err)
		}
		if len(deadLetters) != 0 {
			for _, dead := range deadLetters {
				t.Errorf("unexpected dead letter for event %s: action=%q reason=%q", dead.EventID, dead.ActionType, dead.FailureReason)
			}
		}

		alerts, err := alertStore.List(ctx, domain.AlertFilter{})
		if err != nil {
			t.Fatal(err)
		}
		assertPersistedAlertRoutes(t, alerts)

		for _, deviceID := range []string{"d-01", "d-02"} {
			for _, target := range []string{"pager", "email"} {
				filtered, err := alertStore.List(ctx, domain.AlertFilter{DeviceID: deviceID, Target: target})
				if err != nil {
					t.Errorf("query alert device=%s target=%s: %v", deviceID, target, err)
					continue
				}
				if len(filtered) != 1 {
					t.Errorf("query alert device=%s target=%s returned %d records, want 1", deviceID, target, len(filtered))
				}

				stateKey := action.AlertStateKey(target, deviceID)
				byStateKey, err := alertStore.List(ctx, domain.AlertFilter{StateKey: stateKey})
				if err != nil {
					t.Errorf("query alert state_key=%q: %v", stateKey, err)
					continue
				}
				if len(byStateKey) != 1 || byStateKey[0].DeviceID != deviceID || byStateKey[0].Target != target {
					t.Errorf("query alert state_key=%q returned %+v, want only %s/%s", stateKey, byStateKey, deviceID, target)
				}
			}
		}
	})
}

func alertTestInput(eventID, deviceID string) AcceptInput {
	return AcceptInput{
		EventID:         eventID,
		SourceGatewayID: "gw-01",
		DeviceID:        deviceID,
		DeviceType:      "sensor",
		Metric:          "temp",
		Value:           95,
		Unit:            "C",
		Labels:          map[string]string{},
	}
}

func assertAlertCenterRoutes(t *testing.T, items []AlertItem, want []string) {
	t.Helper()
	if len(items) != len(want) {
		t.Errorf("alert center record count = %d, want %d", len(items), len(want))
	}
	seen := make(map[string]bool)
	for _, item := range items {
		seen[item.DeviceID+"/"+item.Target] = true
	}
	for _, key := range want {
		if !seen[key] {
			t.Errorf("alert center is missing %s", key)
		}
	}
}

func assertPersistedAlertRoutes(t *testing.T, alerts []domain.Alert) {
	t.Helper()
	if len(alerts) != 4 {
		t.Errorf("SQLite alert count = %d, want 4", len(alerts))
	}

	stateKeys := make(map[string]string)
	for _, alert := range alerts {
		key := alert.DeviceID + "/" + alert.Target
		stateKeys[key] = alert.StateKey
		if alert.Metric != "temp" || alert.Value != 95 {
			t.Errorf("persisted alert %s metric/value = %s/%v, want temp/95", key, alert.Metric, alert.Value)
		}
		if alert.StateKey == "" {
			t.Errorf("persisted alert %s has an empty state key", key)
		}
		if want := action.AlertStateKey(alert.Target, alert.DeviceID); alert.StateKey != want {
			t.Errorf("persisted alert %s state key = %q, want %q", key, alert.StateKey, want)
		}
	}

	for _, key := range []string{"d-01/pager", "d-01/email", "d-02/pager", "d-02/email"} {
		if _, ok := stateKeys[key]; !ok {
			t.Errorf("SQLite alerts are missing %s", key)
		}
	}
	if stateKeys["d-01/pager"] != "" && stateKeys["d-01/pager"] == stateKeys["d-02/pager"] {
		t.Errorf("persisted pager state key does not distinguish devices: d-01=%q d-02=%q", stateKeys["d-01/pager"], stateKeys["d-02/pager"])
	}
	if stateKeys["d-01/pager"] != "" && stateKeys["d-01/pager"] == stateKeys["d-01/email"] {
		t.Errorf("persisted d-01 state key does not distinguish targets: pager=%q email=%q", stateKeys["d-01/pager"], stateKeys["d-01/email"])
	}
}
