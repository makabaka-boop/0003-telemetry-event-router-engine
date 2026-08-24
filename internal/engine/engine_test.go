package engine

import (
	"encoding/json"
	"testing"

	"telemetry-event-router/internal/domain"
)

func rule(priority int, mode, match, actions string, enabled bool) domain.Rule {
	return domain.Rule{
		ID:          int64(priority),
		Name:        "r",
		Priority:    priority,
		Enabled:     enabled,
		RoutingMode: mode,
		Status:      domain.RuleStatusActive,
		Match:       json.RawMessage(match),
		Actions:     json.RawMessage(actions),
		Version:     1,
	}
}

func event(deviceType, metric string, value float64, labels string) domain.Event {
	return domain.Event{
		EventID:    "e1",
		DeviceType: deviceType,
		Metric:     metric,
		Value:      value,
		Labels:     json.RawMessage(labels),
	}
}

func TestMatchThreshold(t *testing.T) {
	r := rule(1, domain.RoutingModeShortCircuit,
		`{"device_type":"motor","metric":"temp","min_value":80}`, "[]", true)
	ev := event("motor", "temp", 95, `{}`)
	ok, err := Match(r, ev)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("expected match")
	}
	ev.Value = 50
	ok, _ = Match(r, ev)
	if ok {
		t.Fatal("expected no match below threshold")
	}
}

func TestMatchLabels(t *testing.T) {
	r := rule(1, domain.RoutingModeShortCircuit,
		`{"labels":{"site":"a"}}`, "[]", true)
	ev := event("motor", "temp", 10, `{"site":"a"}`)
	ok, err := Match(r, ev)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("expected label match")
	}
	ev.Labels = json.RawMessage(`{"site":"b"}`)
	ok, _ = Match(r, ev)
	if ok {
		t.Fatal("expected no label match")
	}
}

func TestPriorityShortCircuitVsContinue(t *testing.T) {
	low := rule(10, domain.RoutingModeContinue, `{"device_type":"motor"}`, "[]", true)
	high := rule(1, domain.RoutingModeShortCircuit, `{"metric":"temp"}`, "[]", true)
	rules := []domain.Rule{low, high}
	SortRules(rules)
	if rules[0].Priority != 1 {
		t.Fatalf("expected priority sort, got %d", rules[0].Priority)
	}
	ev := event("motor", "temp", 10, `{}`)
	matched, err := MatchRules(rules, ev)
	if err != nil {
		t.Fatal(err)
	}
	selected := SelectRules(matched)
	if len(selected) != 1 {
		t.Fatalf("short_circuit should keep 1 rule, got %d", len(selected))
	}
	if selected[0].Priority != 1 {
		t.Fatalf("expected highest priority rule, got %d", selected[0].Priority)
	}
}
