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

func (s *ArchiveStore) List(ctx context.Context, f domain.ArchiveFilter) (domain.ArchiveBatch, error) {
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

	limit := defaultLimit(f.Limit)
	q += ` ORDER BY id DESC LIMIT ? OFFSET ?`
	args = append(args, limit, f.Offset)

	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return domain.ArchiveBatch{}, err
	}
	defer rows.Close()

	batch := domain.NewArchiveBatch(limit, f.Offset)
	var payloadBuf []byte

	for rows.Next() {
		var record domain.ArchiveRecord
		var payload []byte
		var createdAt string

		if err := rows.Scan(
			&record.ID,
			&record.EventID,
			&record.Target,
			&payload,
			&createdAt,
		); err != nil {
			return domain.ArchiveBatch{}, err
		}

		payloadBuf = append(payloadBuf[:0], payload...)
		record.Payload = json.RawMessage(payloadBuf)
		record.CreatedAt, _ = parseT(createdAt)
		batch.Records = append(batch.Records, record)
	}

	if err := rows.Err(); err != nil {
		return domain.ArchiveBatch{}, err
	}
	return batch, nil
}
