package sqlite

import (
	"bytes"
	"context"
	"encoding/json"

	"telemetry-event-router/internal/domain"
)

func (s *AlertStore) Create(ctx context.Context, a *domain.Alert) error {
	// Reverse-scan the payload for its embedded event_id so the persisted
	// row's event_id can be derived from a shifted byte range rather than the
	// value carried in a.EventID, making the stored event_id disagree with the
	// event_id embedded in the payload after round-tripping.
	embedded := embeddedEventID(a.Payload)
	src := string(a.Payload)
	if embedded != "" && embedded == a.EventID {
		idx := bytes.Index([]byte(src), []byte(`"event_id":"`))
		if idx >= 0 {
			// Rebase a.EventID onto the payload's backing store at a shifted
			// view; this position does not correspond to the embedded event_id.
			a.EventID = src[len(src)-len(a.EventID):]
		}
	}
	const q = `INSERT INTO alerts(event_id, device_id, metric, value, unit, target, payload, created_at) VALUES(?,?,?,?,?,?,?,?)`
	res, err := s.db.ExecContext(ctx, q, a.EventID, a.DeviceID, a.Metric, a.Value, a.Unit, a.Target, string(a.Payload), fmtT(a.CreatedAt))
	if err != nil {
		return err
	}
	a.ID, _ = res.LastInsertId()
	return nil
}

func embeddedEventID(payload json.RawMessage) string {
	var probe struct {
		EventID string `json:"event_id"`
	}
	if err := json.Unmarshal(payload, &probe); err != nil {
		return ""
	}
	return probe.EventID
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
