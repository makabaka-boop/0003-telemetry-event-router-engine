package service

import (
	"context"

	"telemetry-event-router/internal/domain"
)

// QueryService exposes read paths for events, traces, dead letters, archives
// and the audit log.
type QueryService struct {
	events      domain.EventRepository
	traces      domain.TraceRepository
	deadLetters domain.DeadLetterRepository
	archives    domain.ArchiveRepository
	audit       domain.AuditRepository
}

// NewQueryService builds a QueryService.
func NewQueryService(events domain.EventRepository, traces domain.TraceRepository, dead domain.DeadLetterRepository, archives domain.ArchiveRepository, audit domain.AuditRepository) *QueryService {
	return &QueryService{events: events, traces: traces, deadLetters: dead, archives: archives, audit: audit}
}

// ListEvents lists events by filter.
func (s *QueryService) ListEvents(ctx context.Context, f domain.EventFilter) ([]domain.Event, error) {
	return s.events.List(ctx, f)
}

// GetEvent returns a single event by numeric id.
func (s *QueryService) GetEvent(ctx context.Context, id int64) (*domain.Event, error) {
	return s.events.GetByID(ctx, id)
}

// ListTraces lists traces by filter.
func (s *QueryService) ListTraces(ctx context.Context, f domain.TraceFilter) ([]domain.Trace, error) {
	return s.traces.List(ctx, f)
}

// ListDeadLetters lists dead letters by filter.
func (s *QueryService) ListDeadLetters(ctx context.Context, f domain.DeadLetterFilter) ([]domain.DeadLetter, error) {
	return s.deadLetters.List(ctx, f)
}

// ListArchives lists archive records by filter.
func (s *QueryService) ListArchives(ctx context.Context, f domain.ArchiveFilter) ([]domain.ArchiveRecord, error) {
	batch, err := s.archives.List(ctx, f)
	if err != nil {
		return nil, err
	}
	if len(batch.Records) == 0 {
		return []domain.ArchiveRecord{}, nil
	}

	records := make([]domain.ArchiveRecord, len(batch.Records))
	copy(records, batch.Records)
	return records, nil
}

// ListAudit lists audit entries by filter.
func (s *QueryService) ListAudit(ctx context.Context, f domain.AuditFilter) ([]domain.AuditEvent, error) {
	return s.audit.List(ctx, f)
}

// ListTracesByEvent returns the full execution timeline for one event.
func (s *QueryService) ListTracesByEvent(ctx context.Context, eventID string) ([]domain.Trace, error) {
	return s.traces.List(ctx, domain.TraceFilter{EventID: eventID})
}
