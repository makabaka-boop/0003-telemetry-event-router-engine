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

// routeExecution separates repository work from action execution while an
// event is being evaluated against the active rules.
type routeExecution struct {
	requestCtx context.Context
	actionCtx  context.Context
}

func newRouteExecution(ctx context.Context) routeExecution {
	return routeExecution{
		requestCtx: action.RequestContext(ctx),
		actionCtx:  ctx,
	}
}

func (e routeExecution) actionCall(ev domain.Event, rule domain.Rule, def domain.ActionDef, payload []byte) actionExecutionCall {
	return actionExecutionCall{
		requestCtx: e.requestCtx,
		actionCtx:  e.actionCtx,
		event:      ev,
		rule:       rule,
		definition: def,
		payload:    payload,
	}
}

// actionExecutionCall contains the immutable inputs for one selected action.
type actionExecutionCall struct {
	requestCtx context.Context
	actionCtx  context.Context
	event      domain.Event
	rule       domain.Rule
	definition domain.ActionDef
	payload    []byte
}

func (c actionExecutionCall) execute(exec action.Executor, runner *retry.Runner) error {
	fn := func() error {
		return exec.Execute(c.actionCtx, c.definition, c.payload)
	}
	return runner.Do(c.actionCtx, c.definition, fn)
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
	requestCtx := action.RequestContext(ctx)
	if _, err := s.events.GetByEventID(requestCtx, in.EventID); err == nil {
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
	if err := s.events.Create(requestCtx, ev); err != nil {
		return "", err
	}
	if s.audit != nil {
		_ = s.audit.Record(requestCtx, domain.AuditEventCreated, "event", in.EventID, "gateway", map[string]string{"device_id": in.DeviceID})
	}
	if err := s.RouteEvent(ctx, *ev); err != nil {
		_ = s.events.UpdateStatus(requestCtx, ev.ID, domain.EventStatusAccepted)
		return domain.EventStatusAccepted, nil
	}
	if err := s.events.UpdateStatus(requestCtx, ev.ID, domain.EventStatusRouted); err != nil {
		return "", err
	}
	return domain.EventStatusRouted, nil
}

// RouteEvent evaluates rules and executes actions for an already-persisted
// event, recording traces and dead letters. It is shared by Accept, Replay and
// Reroute so all three produce an identical execution trail.
func (s *EventService) RouteEvent(ctx context.Context, ev domain.Event) error {
	execution := newRouteExecution(ctx)
	rules, err := s.rules.List(execution.requestCtx)
	if err != nil {
		return err
	}
	return s.routeWithRules(execution, ev, rules)
}

func (s *EventService) routeWithRules(execution routeExecution, ev domain.Event, rules []domain.Rule) error {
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
		for _, def := range actions {
			if !def.Enabled {
				continue
			}
			call := execution.actionCall(ev, rule, def, payload)
			if err := s.executeAction(call); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *EventService) executeAction(call actionExecutionCall) error {
	start := time.Now()
	exec := s.reg.For(call.definition.Type)
	if exec == nil {
		return fmt.Errorf("unknown action type %q", call.definition.Type)
	}

	err := call.execute(exec, s.runner)
	attempts := attemptCount(err, call.definition)

	duration := time.Since(start).Milliseconds()
	status := domain.ActionStatusSuccess
	errMsg := ""
	if err != nil {
		status = domain.ActionStatusFailed
		errMsg = err.Error()
	}
	trace := &domain.Trace{
		EventID:      call.event.EventID,
		RuleID:       call.rule.ID,
		RuleVersion:  call.rule.Version,
		Matched:      true,
		ActionType:   call.definition.Type,
		ActionStatus: status,
		Attempt:      attempts,
		ErrorMessage: errMsg,
		DurationMs:   duration,
		CreatedAt:    time.Now().UTC(),
	}
	if err := s.traces.Create(call.requestCtx, trace); err != nil {
		return err
	}
	if err != nil {
		return s.scheduleDeadLetter(call.requestCtx, trace, call.event, call.rule, call.definition, call.payload, err)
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
