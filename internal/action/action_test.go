package action

import (
	"testing"
	"time"

	"telemetry-event-router/internal/domain"
)

func TestSignerRoundTrip(t *testing.T) {
	s := NewSigner("secret")
	sig := s.Sign([]byte(`{"value":1}`))
	if sig == "" {
		t.Fatal("expected non-empty signature")
	}
	if !s.Verify([]byte(`{"value":1}`), sig) {
		t.Fatal("expected verification to pass")
	}
	if s.Verify([]byte(`{"value":2}`), sig) {
		t.Fatal("expected verification to fail on tampered payload")
	}
}

func TestCircuitBreakerOpensAndHalfOpens(t *testing.T) {
	b := NewCircuitBreaker(2, time.Hour)
	if !b.Allow("t") {
		t.Fatal("expected allow initially")
	}
	b.Record("t", false, 0)
	b.Record("t", false, 0)
	if b.Allow("t") {
		t.Fatal("expected circuit open after 2 failures")
	}
	// Half-open after a short cooldown.
	b2 := NewCircuitBreaker(2, time.Millisecond)
	b2.Record("t", false, 0)
	b2.Record("t", false, 0)
	time.Sleep(5 * time.Millisecond)
	if !b2.Allow("t") {
		t.Fatal("expected half-open after cooldown")
	}
}

func TestAlertDeadBandAndRepeatSuppression(t *testing.T) {
	a := NewAlerter(AlertPolicy{
		DeadBand:      time.Hour,
		RepeatWindow:  time.Hour,
		RaiseMetric:   "temp",
		RaiseOperator: ">=",
		RaiseValue:    80,
	})
	accepted := 0
	a.SetOnAccept(func(string, []byte) { accepted++ })
	def := domain.ActionDef{Type: domain.ActionTypeAlert, Target: "pager"}
	payload := []byte(`{"event_id":"e1","device_id":"d1","metric":"temp","value":90}`)

	if err := a.Execute(nil, def, payload); err != nil {
		t.Fatalf("expected first alert accepted, got %v", err)
	}
	// Repeat within window is suppressed.
	if err := a.Execute(nil, def, payload); err == nil {
		t.Fatal("expected repeat alert suppressed")
	}
	if accepted != 1 {
		t.Fatalf("expected 1 accepted alert, got %d", accepted)
	}
}

func TestAlertRepeatWindowShorterThanDeadBand(t *testing.T) {
	a := NewAlerter(AlertPolicy{
		DeadBand:      time.Hour,
		RepeatWindow:  time.Millisecond,
		RaiseMetric:   "temp",
		RaiseOperator: ">=",
		RaiseValue:    80,
	})
	accepted := 0
	a.SetOnAccept(func(string, []byte) { accepted++ })
	def := domain.ActionDef{Type: domain.ActionTypeAlert, Target: "pager"}
	payload := []byte(`{"event_id":"e1","device_id":"d1","metric":"temp","value":90}`)

	if err := a.Execute(nil, def, payload); err != nil {
		t.Fatalf("first raise should be accepted: %v", err)
	}
	// A repeat within the repeat window is suppressed.
	if err := a.Execute(nil, def, payload); err == nil {
		t.Fatal("repeat within window should be suppressed")
	}
	// After the repeat window but still inside the dead band, the raise must
	// re-alarm; the dead-band branch must not swallow it.
	time.Sleep(5 * time.Millisecond)
	err := a.Execute(nil, def, payload)
	if se, ok := err.(*SuppressedError); ok {
		t.Fatalf("raise outside repeat window should re-alarm, got suppression state=%q", se.State)
	}
	if err != nil {
		t.Fatalf("raise outside repeat window should re-alarm, got %v", err)
	}
	if accepted != 2 {
		t.Fatalf("expected 2 accepted alerts, got %d", accepted)
	}
}

func TestAlertClearTransition(t *testing.T) {
	a := NewAlerter(AlertPolicy{
		DeadBand:      time.Hour,
		RepeatWindow:  time.Hour,
		RaiseMetric:   "temp",
		RaiseOperator: ">=",
		RaiseValue:    80,
		ClearMetric:   "temp",
		ClearOperator: "<=",
		ClearValue:    30,
	})
	def := domain.ActionDef{Type: domain.ActionTypeAlert, Target: "pager"}
	if err := a.Execute(nil, def, []byte(`{"event_id":"e1","metric":"temp","value":90}`)); err != nil {
		t.Fatal(err)
	}
	// Clear event is suppressed (no alarm raised).
	if err := a.Execute(nil, def, []byte(`{"event_id":"e2","metric":"temp","value":10}`)); err == nil {
		t.Fatal("expected clear event suppressed")
	}
}
