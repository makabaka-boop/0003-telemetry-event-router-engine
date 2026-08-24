package service

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	"telemetry-event-router/internal/domain"
	"telemetry-event-router/internal/engine"
)

// RuleService manages rule CRUD, version retention, lifecycle transitions
// (draft/publish/archive), dry-run evaluation and import/export.
type RuleService struct {
	rules domain.RuleRepository
	audit *AuditService
}

// NewRuleService builds a RuleService. audit may be nil to skip recording.
func NewRuleService(rules domain.RuleRepository, audit *AuditService) *RuleService {
	return &RuleService{rules: rules, audit: audit}
}

// RuleInput is the DTO for creating or updating a rule.
type RuleInput struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Priority    int             `json:"priority"`
	Enabled     bool            `json:"enabled"`
	RoutingMode string          `json:"routing_mode"`
	Match       json.RawMessage `json:"match"`
	Actions     json.RawMessage `json:"actions"`
}

// ChangeInput carries an optional change reason and actor for an update.
type ChangeInput struct {
	ChangeReason string `json:"change_reason"`
	ChangedBy    string `json:"changed_by"`
}

// Create validates and stores a new rule (version 1) with a history snapshot.
// A rule without an explicit status starts as a draft.
func (s *RuleService) Create(ctx context.Context, in RuleInput, change ChangeInput) (*domain.Rule, error) {
	if err := validateRuleInput(in); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	r := &domain.Rule{
		Name:        in.Name,
		Description: in.Description,
		Priority:    in.Priority,
		Enabled:     in.Enabled,
		RoutingMode: defaultRoutingMode(in.RoutingMode),
		Match:       in.Match,
		Actions:     in.Actions,
		Version:     1,
		Status:      domain.RuleStatusDraft,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if err := s.rules.Create(ctx, r); err != nil {
		return nil, err
	}
	if err := s.recordHistory(ctx, r, reasonOr(change.ChangeReason, "create"), change.ChangedBy); err != nil {
		return nil, err
	}
	s.auditEvent(ctx, domain.AuditRuleCreated, r, change.ChangedBy)
	return r, nil
}

// Update applies changes, bumps the version, and records a history snapshot.
func (s *RuleService) Update(ctx context.Context, id int64, in RuleInput, change ChangeInput) (*domain.Rule, error) {
	if err := validateRuleInput(in); err != nil {
		return nil, err
	}
	r, err := s.rules.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	r.Name = in.Name
	r.Description = in.Description
	r.Priority = in.Priority
	r.Enabled = in.Enabled
	r.RoutingMode = defaultRoutingMode(in.RoutingMode)
	r.Match = in.Match
	r.Actions = in.Actions
	r.Version++
	r.UpdatedAt = time.Now().UTC()
	if err := s.rules.Update(ctx, r); err != nil {
		return nil, err
	}
	if err := s.recordHistory(ctx, r, reasonOr(change.ChangeReason, "update"), change.ChangedBy); err != nil {
		return nil, err
	}
	s.auditEvent(ctx, domain.AuditRuleUpdated, r, change.ChangedBy)
	return r, nil
}

// Disable marks a rule disabled and records history.
func (s *RuleService) Disable(ctx context.Context, id int64, change ChangeInput) (*domain.Rule, error) {
	r, err := s.rules.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	r.Enabled = false
	r.Status = domain.RuleStatusDisabled
	r.UpdatedAt = time.Now().UTC()
	r.Version++
	if err := s.rules.Update(ctx, r); err != nil {
		return nil, err
	}
	if err := s.recordHistory(ctx, r, reasonOr(change.ChangeReason, "disable"), change.ChangedBy); err != nil {
		return nil, err
	}
	s.auditEvent(ctx, domain.AuditRuleDisabled, r, change.ChangedBy)
	return r, nil
}

// Publish promotes a draft rule to active so it participates in matching.
func (s *RuleService) Publish(ctx context.Context, id int64, change ChangeInput) (*domain.Rule, error) {
	r, err := s.rules.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if r.Status == domain.RuleStatusArchived {
		return nil, domain.ErrValidation
	}
	r.Status = domain.RuleStatusActive
	r.Enabled = true
	r.UpdatedAt = time.Now().UTC()
	r.Version++
	if err := s.rules.Update(ctx, r); err != nil {
		return nil, err
	}
	if err := s.recordHistory(ctx, r, reasonOr(change.ChangeReason, "publish"), change.ChangedBy); err != nil {
		return nil, err
	}
	s.auditEvent(ctx, domain.AuditRulePublished, r, change.ChangedBy)
	return r, nil
}

// Archive marks a rule archived so it no longer matches.
func (s *RuleService) Archive(ctx context.Context, id int64, change ChangeInput) (*domain.Rule, error) {
	r, err := s.rules.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	r.Status = domain.RuleStatusArchived
	r.ArchivedAt = &now
	r.UpdatedAt = now
	r.Version++
	if err := s.rules.Update(ctx, r); err != nil {
		return nil, err
	}
	if err := s.recordHistory(ctx, r, reasonOr(change.ChangeReason, "archive"), change.ChangedBy); err != nil {
		return nil, err
	}
	s.auditEvent(ctx, domain.AuditRuleArchived, r, change.ChangedBy)
	return r, nil
}

// DryRun evaluates a rule (draft or active) against an event without executing
// actions, returning the full timeline.
func (s *RuleService) DryRun(ctx context.Context, id int64, ev domain.Event) ([]map[string]any, error) {
	r, err := s.rules.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	matched, err := engine.Match(*r, ev)
	if err != nil {
		return nil, err
	}
	actions, err := engine.ParseActions(*r)
	if err != nil {
		return nil, err
	}
	var actionList []map[string]any
	for _, a := range actions {
		actionList = append(actionList, map[string]any{"type": a.Type, "target": a.Target, "enabled": a.Enabled})
	}
	return []map[string]any{{
		"rule_id":      r.ID,
		"name":         r.Name,
		"priority":     r.Priority,
		"routing_mode": r.RoutingMode,
		"matched":      matched,
		"actions":      actionList,
	}}, nil
}

// Get returns a single rule by id.
func (s *RuleService) Get(ctx context.Context, id int64) (*domain.Rule, error) {
	return s.rules.GetByID(ctx, id)
}

// List returns all rules ordered by priority.
func (s *RuleService) List(ctx context.Context) ([]domain.Rule, error) {
	return s.rules.List(ctx)
}

// History returns version snapshots for a rule.
func (s *RuleService) History(ctx context.Context, id int64) ([]domain.RuleHistory, error) {
	if _, err := s.rules.GetByID(ctx, id); err != nil {
		return nil, err
	}
	return s.rules.ListHistory(ctx, id)
}

// Export serializes a rule into a portable JSON document for transfer.
func (s *RuleService) Export(ctx context.Context, id int64) (json.RawMessage, error) {
	r, err := s.rules.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	doc := map[string]any{
		"name":         r.Name,
		"description":  r.Description,
		"priority":     r.Priority,
		"routing_mode": r.RoutingMode,
		"match":        json.RawMessage(r.Match),
		"actions":      json.RawMessage(r.Actions),
		"exported_at":  time.Now().UTC().Format(time.RFC3339),
	}
	return json.Marshal(doc)
}

// ImportInput is the portable rule document accepted by Import.
type ImportInput struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Priority    int             `json:"priority"`
	RoutingMode string          `json:"routing_mode"`
	Match       json.RawMessage `json:"match"`
	Actions     json.RawMessage `json:"actions"`
}

// Import creates a new draft rule from a previously exported document.
func (s *RuleService) Import(ctx context.Context, in ImportInput, change ChangeInput) (*domain.Rule, error) {
	return s.Create(ctx, RuleInput{
		Name:        in.Name,
		Description: in.Description,
		Priority:    in.Priority,
		Enabled:     false,
		RoutingMode: in.RoutingMode,
		Match:       in.Match,
		Actions:     in.Actions,
	}, change)
}

func (s *RuleService) recordHistory(ctx context.Context, r *domain.Rule, reason, changedBy string) error {
	snapshot, err := json.Marshal(r)
	if err != nil {
		return err
	}
	h := &domain.RuleHistory{
		RuleID:       r.ID,
		Version:      r.Version,
		Snapshot:     snapshot,
		ChangeReason: reason,
		ChangedBy:    changedBy,
		CreatedAt:    time.Now().UTC(),
	}
	return s.rules.AddHistory(ctx, h)
}

func (s *RuleService) auditEvent(ctx context.Context, eventType string, r *domain.Rule, actor string) {
	if s.audit == nil {
		return
	}
	_ = s.audit.Record(ctx, eventType, "rule", fmtID(r.ID), actor, map[string]any{"name": r.Name, "version": r.Version})
}

func reasonOr(reason, fallback string) string {
	if reason != "" {
		return reason
	}
	return fallback
}

func fmtID(id int64) string {
	return strconv.FormatInt(id, 10)
}

func validateRuleInput(in RuleInput) error {
	if in.Name == "" {
		return domain.ErrValidation
	}
	if in.RoutingMode != "" && in.RoutingMode != domain.RoutingModeShortCircuit && in.RoutingMode != domain.RoutingModeContinue {
		return domain.ErrValidation
	}
	if len(in.Match) == 0 || !json.Valid(in.Match) {
		return domain.ErrValidation
	}
	if len(in.Actions) == 0 || !json.Valid(in.Actions) {
		return domain.ErrValidation
	}
	var actions []domain.ActionDef
	if err := json.Unmarshal(in.Actions, &actions); err != nil {
		return domain.ErrValidation
	}
	if len(actions) == 0 {
		return domain.ErrValidation
	}
	for _, a := range actions {
		switch a.Type {
		case domain.ActionTypeForward, domain.ActionTypeArchive, domain.ActionTypeAlert:
		default:
			return domain.ErrValidation
		}
		if a.Target == "" {
			return domain.ErrValidation
		}
	}
	return nil
}

func defaultRoutingMode(m string) string {
	if m == "" {
		return domain.RoutingModeShortCircuit
	}
	return m
}
