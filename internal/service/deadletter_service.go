package service

import (
	"context"
	"encoding/json"
	"time"

	"telemetry-event-router/internal/action"
	"telemetry-event-router/internal/domain"
)

// DeadLetterService handles dead-letter replay and scheduling.
type DeadLetterService struct {
	deadLetters domain.DeadLetterRepository
	reg         *action.Registry
	audit       *AuditService
}

// NewDeadLetterService wires the dead-letter replay dependencies.
func NewDeadLetterService(dead domain.DeadLetterRepository, reg *action.Registry, audit *AuditService) *DeadLetterService {
	return &DeadLetterService{deadLetters: dead, reg: reg, audit: audit}
}

// Replay re-executes a dead-lettered action and marks it resolved on success.
func (s *DeadLetterService) Replay(ctx context.Context, id int64) (*domain.DeadLetter, error) {
	d, err := s.deadLetters.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if d.Status == domain.DeadLetterStatusResolved {
		return d, nil
	}
	var fp domain.FailurePayload
	if len(d.Payload) > 0 {
		_ = json.Unmarshal(d.Payload, &fp)
	}
	if fp.Target == "" {
		// Fallback for legacy payloads: derive target from the raw payload.
		fp.Target = legacyTarget(d.Payload)
	}
	def := domain.ActionDef{Type: d.ActionType, Target: fp.Target}
	exec := s.reg.For(def.Type)
	if exec == nil {
		return nil, domain.ErrValidation
	}
	if err := exec.Execute(ctx, def, fp.Event); err != nil {
		return d, err
	}
	if err := s.deadLetters.UpdateStatus(ctx, id, domain.DeadLetterStatusResolved); err != nil {
		return nil, err
	}
	d.Status = domain.DeadLetterStatusResolved
	d.UpdatedAt = time.Now().UTC()
	if s.audit != nil {
		_ = s.audit.Record(ctx, domain.AuditDeadReplayed, "dead_letter", fmtID(id), "operator", nil)
	}
	return d, nil
}

func legacyTarget(payload []byte) string {
	var wrapper struct {
		Target string `json:"target"`
	}
	if len(payload) > 0 && payload[0] == '{' {
		_ = json.Unmarshal(payload, &wrapper)
	}
	return wrapper.Target
}
