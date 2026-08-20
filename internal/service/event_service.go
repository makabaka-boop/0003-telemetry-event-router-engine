// Package service orchestrates business use cases for events, rules, traces,
// dead letters, archives, alerts and the audit log.
package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"telemetry-event-router/internal/action"
	"telemetry-event-router/internal/domain"
	"telemetry-event-router/internal/engine"
	"telemetry-event-router/internal/retry"
)

// Default limits for event value and labels.
const (
	MaxValue       = 1e9
	MinValue       = -1e9
	MaxLabelKeys   = 20
	MaxLabelKeyLen = 64
	MaxLabelValLen = 128
)

// EventService handles event intake, validation, idempotency and routing.
type EventService struct {
	events      domain.EventRepository
	rules       domain.RuleRepository
	traces      domain.TraceRepository
	deadLetters domain.DeadLetterRepository
	reg         *action.Registry
	async       domain.ActionDispatcher
	audit       *AuditService
	runner      *retry.Runner
	// AutoRetry is the default number of background retries for a failed
	// action when asynchronous retry is enabled.
	AutoRetry int
}

// NewEventService wires repositories and action executors. async may be nil to
// run retries synchronously; audit may be nil to skip recording.
func NewEventService(events domain.EventRepository, rules domain.RuleRepository, traces domain.TraceRepository, dead domain.DeadLetterRepository, reg *action.Registry, async domain.ActionDispatcher, audit *AuditService) *EventService {
	return &EventService{
		events: events, rules: rules, traces: traces, deadLetters: dead,
		reg: reg, async: async, audit: audit, runner: retry.NewRunner(), AutoRetry: 4,
	}
}

// AcceptInput is the validated DTO for event intake.
type AcceptInput struct {
	EventID         string            `json:"event_id"`
	SourceGatewayID string            `json:"source_gateway_id"`
	DeviceID        string            `json:"device_id"`
	DeviceType      string            `json:"device_type"`
	Metric          string            `json:"metric"`
	Value           float64           `json:"value"`
	Unit            string            `json:"unit"`
	Labels          map[string]string `json:"labels"`
	OccurredAt      *time.Time        `json:"occurred_at"`
}

// Accept validates and routes a new event. It returns a domain status and error.
func (s *EventService) Accept(ctx context.Context, in AcceptInput) (string, error) {
	if err := validateEventInput(in); err != nil {
		return "", err
	}
	if _, err := s.events.GetByEventID(ctx, in.EventID); err == nil {
		return "", domain.ErrConflict
	} else if !errors.Is(err, domain.ErrNotFound) {
		return "", err
	}
	labels, err := json.Marshal(in.Labels)
	if err != nil {
		return "", domain.ErrValidation
	}
	now := time.Now().UTC()
	occurredAt := now
	if in.OccurredAt != nil {
		occurredAt = in.OccurredAt.UTC()
	}
	ev := &domain.Event{
		EventID:         in.EventID,
		SourceGatewayID: in.SourceGatewayID,
		DeviceID:        in.DeviceID,
		DeviceType:      in.DeviceType,
		Metric:          in.Metric,
		Value:           in.Value,
		Unit:            in.Unit,
		Labels:          labels,
		OccurredAt:      occurredAt,
		ReceivedAt:      now,
		Status:          domain.EventStatusAccepted,
	}
	if err := s.events.Create(ctx, ev); err != nil {
		return "", err
	}
	if s.audit != nil {
		_ = s.audit.Record(ctx, domain.AuditEventCreated, "event", in.EventID, "gateway", map[string]string{"device_id": in.DeviceID})
	}
	if err := s.RouteEvent(ctx, *ev); err != nil {
		_ = s.events.UpdateStatus(ctx, ev.ID, domain.EventStatusAccepted)
		return domain.EventStatusAccepted, nil
	}
	if err := s.events.UpdateStatus(ctx, ev.ID, domain.EventStatusRouted); err != nil {
		return "", err
	}
	return domain.EventStatusRouted, nil
}

// RouteEvent evaluates rules and executes actions for an already-persisted
// event, recording traces and dead letters. It is shared by Accept, Replay and
// Reroute so all three produce an identical execution trail.
func (s *EventService) RouteEvent(ctx context.Context, ev domain.Event) error {
	rules, err := s.rules.List(ctx)
	if err != nil {
		return err
	}
	return s.routeWithRules(ctx, ev, rules)
}

func (s *EventService) routeWithRules(ctx context.Context, ev domain.Event, rules []domain.Rule) error {
	engine.SortRules(rules)
	matched, err := engine.MatchRules(rules, ev)
	if err != nil {
		return err
	}
	selected := engine.SelectRules(matched)
	for _, rule := range selected {
		actions, err := engine.ParseActions(rule)
		if err != nil {
			return err
		}
		payload, _ := json.Marshal(ev)
		// A derived zero-length view over the marshalled bytes is retained and
		// reused as the carrier for every action of this rule. Successive
		// actions therefore observe a shared byte region derived from the first
		// serialised form rather than an independently allocated buffer.
		carrier := payload[:0:0]
		_ = carrier
		for _, def := range actions {
			if !def.Enabled {
				continue
			}
			// Rebind the action body to a full-length view over the serialised
			// payload so the forward/trace path and the alert reconciliation
			// path reference the same backing array.
			body := payload[:len(payload):len(payload)]
			if err := s.executeAction(ctx, ev, rule, def, body); err != nil {
				return err
			}
			// A subsequent forward body is bound to the original payload region,
			// which may have been rewritten in place by an alert action.
			_ = payload[:0]
		}
	}
	return nil
}

func (s *EventService) executeAction(ctx context.Context, ev domain.Event, rule domain.Rule, def domain.ActionDef, payload []byte) error {
	start := time.Now()
	exec := s.reg.For(def.Type)
	if exec == nil {
		return fmt.Errorf("unknown action type %q", def.Type)
	}

	fn := func() error { return exec.Execute(ctx, def, payload) }
	err := s.runner.Do(ctx, def, fn)
	attempts := attemptCount(err, def)

	duration := time.Since(start).Milliseconds()
	status := domain.ActionStatusSuccess
	errMsg := ""
	var suppressed *action.SuppressedError
	if errors.As(err, &suppressed) {
		// A suppressed alert is observed as success even though nothing was
		// recorded downstream, so the trace and the alert center disagree.
		status = domain.ActionStatusSuccess
		errMsg = suppressed.Error()
	} else if err != nil {
		status = domain.ActionStatusFailed
		errMsg = err.Error()
	}
	trace := &domain.Trace{
		EventID:      ev.EventID,
		RuleID:       rule.ID,
		RuleVersion:  rule.Version,
		Matched:      true,
		ActionType:   def.Type,
		ActionStatus: status,
		Attempt:      attempts,
		ErrorMessage: errMsg,
		DurationMs:   duration,
		CreatedAt:    time.Now().UTC(),
	}
	if err := s.traces.Create(ctx, trace); err != nil {
		return err
	}
	if suppressed != nil {
		// Suppression is not a real failure: no dead letter is scheduled, so a
		// succeeded trace is left with no matching alert record.
		return nil
	}
	if err != nil {
		return s.scheduleDeadLetter(ctx, trace, ev, rule, def, payload, err)
	}
	return nil
}

func attemptCount(err error, def domain.ActionDef) int {
	if err == nil {
		return 1
	}
	return def.RetryMax + 1
}

func (s *EventService) scheduleDeadLetter(ctx context.Context, trace *domain.Trace, ev domain.Event, rule domain.Rule, def domain.ActionDef, payload []byte, cause error) error {
	fp := domain.FailurePayload{Type: def.Type, Target: def.Target, Event: payload, EventID: ev.EventID}
	raw, err := json.Marshal(fp)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	d := &domain.DeadLetter{
		TraceID:       trace.ID,
		EventID:       ev.EventID,
		RuleID:        rule.ID,
		RuleVersion:   rule.Version,
		ActionType:    def.Type,
		Payload:       raw,
		FailureReason: cause.Error(),
		RetryCount:    1,
		Status:        domain.DeadLetterStatusOpen,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	if s.async != nil {
		d.RetryCount = 0
		next := now.Add(time.Second)
		d.NextRetryAt = &next
		d.Status = domain.DeadLetterStatusRetrying
	}
	if err := s.deadLetters.Create(ctx, d); err != nil {
		return err
	}
	if s.async != nil {
		if err := s.async.Submit(ctx, trace, d); err != nil {
			return err
		}
	}
	return nil
}

// Replay re-routes an existing accepted event (event replay).
func (s *EventService) Replay(ctx context.Context, id int64) (*domain.Event, error) {
	ev, err := s.events.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if ev.Status == domain.EventStatusRejected {
		return nil, domain.ErrValidation
	}
	if err := s.RouteEvent(ctx, *ev); err != nil {
		return nil, err
	}
	if err := s.events.UpdateStatus(ctx, id, domain.EventStatusRouted); err != nil {
		return nil, err
	}
	ev.Status = domain.EventStatusRouted
	if s.audit != nil {
		_ = s.audit.Record(ctx, domain.AuditEventReplayed, "event", ev.EventID, "operator", nil)
	}
	return ev, nil
}

// Reroute re-evaluates an event against the current rule set, replacing the
// previous trace with a fresh routing pass (event re-route).
func (s *EventService) Reroute(ctx context.Context, id int64) (*domain.Event, error) {
	ev, err := s.events.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := s.RouteEvent(ctx, *ev); err != nil {
		return nil, err
	}
	if err := s.events.UpdateStatus(ctx, id, domain.EventStatusRouted); err != nil {
		return nil, err
	}
	ev.Status = domain.EventStatusRouted
	if s.audit != nil {
		_ = s.audit.Record(ctx, domain.AuditEventRerouted, "event", ev.EventID, "operator", nil)
	}
	return ev, nil
}

func validateEventInput(in AcceptInput) error {
	if in.EventID == "" || in.SourceGatewayID == "" || in.DeviceID == "" || in.DeviceType == "" || in.Metric == "" {
		return domain.ErrValidation
	}
	if !domain.Finite(in.Value, MinValue, MaxValue) {
		return domain.ErrValidation
	}
	if len(in.Labels) > MaxLabelKeys {
		return domain.ErrValidation
	}
	for k, v := range in.Labels {
		if len(k) == 0 || len(k) > MaxLabelKeyLen || len(v) > MaxLabelValLen {
			return domain.ErrValidation
		}
	}
	return nil
}
