package service

import (
	"context"
	"encoding/json"
	"time"

	"telemetry-event-router/internal/domain"
)

// AuditService records and queries the append-only audit log used to back all
// mutating operations with an immutable trail of who changed what and why.
type AuditService struct {
	audit domain.AuditRepository
}

// NewAuditService builds an audit service over the audit repository.
func NewAuditService(audit domain.AuditRepository) *AuditService {
	return &AuditService{audit: audit}
}

// Record appends an audit event with the given type, entity and metadata.
func (s *AuditService) Record(ctx context.Context, eventType, entityType, entityID, actor string, metadata any) error {
	var meta string
	if metadata != nil {
		if b, err := json.Marshal(metadata); err == nil {
			meta = string(b)
		}
	}
	e := &domain.AuditEvent{
		EventType:  eventType,
		EntityType: entityType,
		EntityID:   entityID,
		Actor:      actor,
		Metadata:   meta,
		CreatedAt:  time.Now().UTC(),
	}
	return s.audit.Create(ctx, e)
}

// List returns audit entries matching the filter.
func (s *AuditService) List(ctx context.Context, f domain.AuditFilter) ([]domain.AuditEvent, error) {
	return s.audit.List(ctx, f)
}
