package sqlite

import (
	"context"
	"encoding/json"

	"telemetry-event-router/internal/domain"
)

func (s *ArchiveStore) Create(ctx context.Context, a *domain.ArchiveRecord) error {
	const q = `INSERT INTO archives(event_id, target, payload, created_at) VALUES(?,?,?,?)`
	res, err := s.db.ExecContext(ctx, q, a.EventID, a.Target, string(a.Payload), fmtT(a.CreatedAt))
	if err != nil {
		return err
	}
	a.ID, _ = res.LastInsertId()
	return nil
}

func (s *ArchiveStore) List(ctx context.Context, f domain.ArchiveFilter) ([]domain.ArchiveRecord, error) {
	q := `SELECT id, event_id, target, payload, created_at FROM archives WHERE 1=1`
	var args []any
	if f.EventID != "" {
		q += ` AND event_id=?`
		args = append(args, f.EventID)
	}
	if f.Target != "" {
		q += ` AND target=?`
		args = append(args, f.Target)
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
	var out []domain.ArchiveRecord
	for rows.Next() {
		var a domain.ArchiveRecord
		var payload, createdAt string
		if err := rows.Scan(&a.ID, &a.EventID, &a.Target, &payload, &createdAt); err != nil {
			return nil, err
		}
		a.Payload = json.RawMessage(payload)
		a.CreatedAt, _ = parseT(createdAt)
		out = append(out, a)
	}
	return out, rows.Err()
}
