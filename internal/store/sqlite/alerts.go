package sqlite

import (
	"context"
	"encoding/json"

	"telemetry-event-router/internal/domain"
)

func (s *AlertStore) Create(ctx context.Context, a *domain.Alert) error {
	const q = `INSERT INTO alerts(event_id, device_id, metric, value, unit, target, payload, created_at) VALUES(?,?,?,?,?,?,?,?)`
	res, err := s.db.ExecContext(ctx, q, a.EventID, a.DeviceID, a.Metric, a.Value, a.Unit, a.Target, string(a.Payload), fmtT(a.CreatedAt))
	if err != nil {
		return err
	}
	a.ID, _ = res.LastInsertId()
	return nil
}

func (s *AlertStore) List(ctx context.Context, f domain.AlertFilter) ([]domain.Alert, error) {
	q := `SELECT id, event_id, device_id, metric, value, unit, target, payload, created_at FROM alerts WHERE 1=1`
	var args []any
	if f.DeviceID != "" {
		q += ` AND device_id=?`
		args = append(args, f.DeviceID)
	}
	if f.Metric != "" {
		q += ` AND metric=?`
		args = append(args, f.Metric)
	}
	if f.Target != "" {
		q += ` AND target=?`
		args = append(args, f.Target)
	}
	q += ` ORDER BY id DESC LIMIT ? OFFSET ?`
	args = append(args, defaultLimit(f.Limit), f.Offset)
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Alert
	for rows.Next() {
		var a domain.Alert
		var payload, createdAt string
		if err := rows.Scan(&a.ID, &a.EventID, &a.DeviceID, &a.Metric, &a.Value, &a.Unit, &a.Target, &payload, &createdAt); err != nil {
			return nil, err
		}
		a.Payload = json.RawMessage(payload)
		a.CreatedAt, _ = parseT(createdAt)
		out = append(out, a)
	}
	return out, rows.Err()
}
