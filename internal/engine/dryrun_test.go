package engine

import (
	"testing"
	"time"

	"telemetry-event-router/internal/domain"
)

func TestEvaluateDryRun(t *testing.T) {
	rules := []domain.Rule{
		rule(1, domain.RoutingModeShortCircuit, `{"device_type":"motor"}`, `[{"type":"archive","target":"a","enabled":true}]`, true),
		rule(2, domain.RoutingModeContinue, `{"device_type":"pump"}`, `[{"type":"alert","target":"p","enabled":true}]`, true),
	}
	ev := event("motor", "temp", 10, `{}`)
	result, err := EvaluateDryRun(rules, ev, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Steps) != 2 {
		t.Fatalf("expected 2 steps, got %d", len(result.Steps))
	}
	if !result.Steps[0].Matched {
		t.Fatal("expected first rule matched")
	}
	if result.Selected != 1 {
		t.Fatalf("expected 1 selected rule, got %d", result.Selected)
	}
}
