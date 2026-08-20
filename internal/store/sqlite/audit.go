package sqlite

import (
	"context"

	"telemetry-event-router/internal/domain"
)

func (s *AuditStore) Create(ctx context.Context, a *domain.AuditEvent) error {
	const q = `INSERT INTO audit_log(event_type, entity_type, entity_id, actor, metadata, created_at) VALUES(?,?,?,?,?,?)`
	res, err := s.db.ExecContext(ctx, q, a.EventType, a.EntityType, a.EntityID, a.Actor, a.Metadata, fmtT(a.CreatedAt))
	if err != nil {
		return err
	}
	a.ID, _ = res.LastInsertId()
	return nil
}

func (s *AuditStore) List(ctx context.Context, f domain.AuditFilter) ([]domain.AuditEvent, error) {
	q := `SELECT id, event_type, entity_type, entity_id, actor, metadata, created_at FROM audit_log WHERE 1=1`
	var args []any
	if f.EventType != "" {
		q += ` AND event_type=?`
		args = append(args, f.EventType)
	}
	if f.EntityType != "" {
		q += ` AND entity_type=?`
		args = append(args, f.EntityType)
	}
	if f.EntityID != "" {
		q += ` AND entity_id=?`
		args = append(args, f.EntityID)
	}
	if !f.Start.IsZero() {
		q += ` AND created_at>=?`
		args = append(args, f.Start)
	}
	if !f.End.IsZero() {
		q += ` AND created_at<=?`
		args = append(args, f.End)
	}
	q += ` ORDER BY id DESC LIMIT ? OFFSET ?`
	args = append(args, defaultLimit(f.Limit), f.Offset)
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.AuditEvent
	for rows.Next() {
		var a domain.AuditEvent
		var createdAt string
		if err := rows.Scan(&a.ID, &a.EventType, &a.EntityType, &a.EntityID, &a.Actor, &a.Metadata, &createdAt); err != nil {
			return nil, err
		}
		a.CreatedAt, _ = parseT(createdAt)
		out = append(out, a)
	}
	return out, rows.Err()
}
