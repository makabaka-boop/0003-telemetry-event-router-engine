// Package sqlite stores domain entities in a single-file SQLite database.
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"telemetry-event-router/internal/domain"
)

// DB wraps the SQLite handle shared by all repositories.
type DB struct {
	db *sql.DB
}

// New opens (or creates) the database, applies migrations and returns a DB.
func New(path string) (*DB, error) {
	db, err := sql.Open("sqlite3", "file:"+path+"?_journal_mode=WAL&_foreign_keys=true")
	if err != nil {
		return nil, err
	}
	if err := migrate(db); err != nil {
		db.Close()
		return nil, err
	}
	return &DB{db: db}, nil
}

// Close closes the underlying database handle.
func (d *DB) Close() error { return d.db.Close() }

// EventStore implements domain.EventRepository.
type EventStore struct{ db *sql.DB }

// RuleStore implements domain.RuleRepository.
type RuleStore struct{ db *sql.DB }

// TraceStore implements domain.TraceRepository.
type TraceStore struct{ db *sql.DB }

// DeadLetterStore implements domain.DeadLetterRepository.
type DeadLetterStore struct{ db *sql.DB }

// ArchiveStore implements domain.ArchiveRepository.
type ArchiveStore struct{ db *sql.DB }

// AlertStore implements domain.AlertRepository.
type AlertStore struct{ db *sql.DB }

// AuditStore implements domain.AuditRepository.
type AuditStore struct{ db *sql.DB }

// Stores returns all repositories backed by the same connection handle.
func (d *DB) Stores() (*EventStore, *RuleStore, *TraceStore, *DeadLetterStore, *ArchiveStore, *AlertStore, *AuditStore) {
	return &EventStore{db: d.db}, &RuleStore{db: d.db}, &TraceStore{db: d.db}, &DeadLetterStore{db: d.db},
		&ArchiveStore{db: d.db}, &AlertStore{db: d.db}, &AuditStore{db: d.db}
}

func timeToPtr(t time.Time) *time.Time { return &t }

func fmtT(t time.Time) string { return t.Format(time.RFC3339Nano) }

func parseT(s string) (time.Time, error) { return time.Parse(time.RFC3339Nano, s) }

// --- EventStore ---

func (s *EventStore) Create(ctx context.Context, e *domain.Event) error {
	const q = `INSERT INTO events(event_id, source_gateway_id, device_id, device_type, metric, value, unit, labels, occurred_at, received_at, status)
		VALUES(?,?,?,?,?,?,?,?,?,?,?)`
	res, err := s.db.ExecContext(ctx, q, e.EventID, e.SourceGatewayID, e.DeviceID, e.DeviceType,
		e.Metric, e.Value, e.Unit, string(e.Labels), fmtT(e.OccurredAt), fmtT(e.ReceivedAt), e.Status)
	if err != nil {
		return fmt.Errorf("create event: %w", err)
	}
	e.ID, _ = res.LastInsertId()
	return nil
}

func (s *EventStore) GetByEventID(ctx context.Context, eventID string) (*domain.Event, error) {
	const q = `SELECT id, event_id, source_gateway_id, device_id, device_type, metric, value, unit, labels, occurred_at, received_at, status FROM events WHERE event_id=?`
	return scanEvent(s.db.QueryRowContext(ctx, q, eventID))
}

func (s *EventStore) GetByID(ctx context.Context, id int64) (*domain.Event, error) {
	const q = `SELECT id, event_id, source_gateway_id, device_id, device_type, metric, value, unit, labels, occurred_at, received_at, status FROM events WHERE id=?`
	return scanEvent(s.db.QueryRowContext(ctx, q, id))
}

func (s *EventStore) List(ctx context.Context, f domain.EventFilter) ([]domain.Event, error) {
	q := `SELECT id, event_id, source_gateway_id, device_id, device_type, metric, value, unit, labels, occurred_at, received_at, status FROM events WHERE 1=1`
	var args []any
	if f.DeviceID != "" {
		q += ` AND device_id=?`
		args = append(args, f.DeviceID)
	}
	if !f.Start.IsZero() {
		q += ` AND occurred_at>=?`
		args = append(args, f.Start)
	}
	if !f.End.IsZero() {
		q += ` AND occurred_at<=?`
		args = append(args, f.End)
	}
	q += ` ORDER BY occurred_at DESC LIMIT ? OFFSET ?`
	args = append(args, defaultLimit(f.Limit), f.Offset)
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Event
	for rows.Next() {
		e, err := scanEventRows(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *e)
	}
	return out, rows.Err()
}

func (s *EventStore) UpdateStatus(ctx context.Context, id int64, status string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE events SET status=? WHERE id=?`, status, id)
	return err
}

// --- RuleStore ---

func (s *RuleStore) Create(ctx context.Context, r *domain.Rule) error {
	const q = `INSERT INTO rules(name, description, priority, enabled, routing_mode, match, actions, version, status, created_at, updated_at)
		VALUES(?,?,?,?,?,?,?,?,?,?,?)`
	res, err := s.db.ExecContext(ctx, q, r.Name, r.Description, r.Priority, r.Enabled, r.RoutingMode,
		string(r.Match), string(r.Actions), r.Version, r.Status, fmtT(r.CreatedAt), fmtT(r.UpdatedAt))
	if err != nil {
		return fmt.Errorf("create rule: %w", err)
	}
	r.ID, _ = res.LastInsertId()
	return nil
}

func (s *RuleStore) Update(ctx context.Context, r *domain.Rule) error {
	const q = `UPDATE rules SET name=?, description=?, priority=?, enabled=?, routing_mode=?, match=?, actions=?, version=?, status=?, updated_at=? WHERE id=?`
	_, err := s.db.ExecContext(ctx, q, r.Name, r.Description, r.Priority, r.Enabled, r.RoutingMode,
		string(r.Match), string(r.Actions), r.Version, r.Status, fmtT(r.UpdatedAt), r.ID)
	return err
}

func (s *RuleStore) GetByID(ctx context.Context, id int64) (*domain.Rule, error) {
	const q = `SELECT id, name, description, priority, enabled, routing_mode, match, actions, version, status, created_at, updated_at, archived_at FROM rules WHERE id=?`
	row := s.db.QueryRowContext(ctx, q, id)
	var r domain.Rule
	var match, actions, createdAt, updatedAt string
	var archivedAt sql.NullString
	if err := row.Scan(&r.ID, &r.Name, &r.Description, &r.Priority, &r.Enabled, &r.RoutingMode,
		&match, &actions, &r.Version, &r.Status, &createdAt, &updatedAt, &archivedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, err
	}
	r.Match = json.RawMessage(match)
	r.Actions = json.RawMessage(actions)
	r.CreatedAt, _ = parseT(createdAt)
	r.UpdatedAt, _ = parseT(updatedAt)
	if archivedAt.Valid && archivedAt.String != "" {
		if tt, err := parseT(archivedAt.String); err == nil {
			r.ArchivedAt = timeToPtr(tt)
		}
	}
	return &r, nil
}

func (s *RuleStore) List(ctx context.Context) ([]domain.Rule, error) {
	const q = `SELECT id, name, description, priority, enabled, routing_mode, match, actions, version, status, created_at, updated_at, archived_at FROM rules ORDER BY priority ASC`
	rows, err := s.db.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Rule
	for rows.Next() {
		var r domain.Rule
		var match, actions, createdAt, updatedAt string
		var archivedAt sql.NullString
		if err := rows.Scan(&r.ID, &r.Name, &r.Description, &r.Priority, &r.Enabled, &r.RoutingMode,
			&match, &actions, &r.Version, &r.Status, &createdAt, &updatedAt, &archivedAt); err != nil {
			return nil, err
		}
		r.Match = json.RawMessage(match)
		r.Actions = json.RawMessage(actions)
		r.CreatedAt, _ = parseT(createdAt)
		r.UpdatedAt, _ = parseT(updatedAt)
		if archivedAt.Valid && archivedAt.String != "" {
			if tt, err := parseT(archivedAt.String); err == nil {
				r.ArchivedAt = timeToPtr(tt)
			}
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *RuleStore) AddHistory(ctx context.Context, h *domain.RuleHistory) error {
	const q = `INSERT INTO rule_history(rule_id, version, snapshot, change_reason, changed_by, created_at) VALUES(?,?,?,?,?,?)`
	res, err := s.db.ExecContext(ctx, q, h.RuleID, h.Version, string(h.Snapshot), h.ChangeReason, h.ChangedBy, fmtT(h.CreatedAt))
	if err != nil {
		return fmt.Errorf("add rule history: %w", err)
	}
	h.ID, _ = res.LastInsertId()
	return nil
}

func (s *RuleStore) ListHistory(ctx context.Context, ruleID int64) ([]domain.RuleHistory, error) {
	const q = `SELECT id, rule_id, version, snapshot, change_reason, changed_by, created_at FROM rule_history WHERE rule_id=? ORDER BY version ASC`
	rows, err := s.db.QueryContext(ctx, q, ruleID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.RuleHistory
	for rows.Next() {
		var h domain.RuleHistory
		var snapshot, createdAt string
		if err := rows.Scan(&h.ID, &h.RuleID, &h.Version, &snapshot, &h.ChangeReason, &h.ChangedBy, &createdAt); err != nil {
			return nil, err
		}
		h.Snapshot = json.RawMessage(snapshot)
		h.CreatedAt, _ = parseT(createdAt)
		out = append(out, h)
	}
	return out, rows.Err()
}

// --- TraceStore ---

func (s *TraceStore) Create(ctx context.Context, t *domain.Trace) error {
	const q = `INSERT INTO traces(event_id, rule_id, rule_version, matched, action_type, action_status, attempt, error_message, duration_ms, created_at) VALUES(?,?,?,?,?,?,?,?,?,?)`
	res, err := s.db.ExecContext(ctx, q, t.EventID, t.RuleID, t.RuleVersion, t.Matched, t.ActionType,
		t.ActionStatus, t.Attempt, t.ErrorMessage, t.DurationMs, fmtT(t.CreatedAt))
	if err != nil {
		return fmt.Errorf("create trace: %w", err)
	}
	t.ID, _ = res.LastInsertId()
	return nil
}

func (s *TraceStore) List(ctx context.Context, f domain.TraceFilter) ([]domain.Trace, error) {
	q := `SELECT t.id, t.event_id, t.rule_id, t.rule_version, t.matched, t.action_type, t.action_status, t.attempt, t.error_message, t.duration_ms, t.created_at FROM traces t`
	var args []any
	var conds []string
	if f.EventID != "" {
		conds = append(conds, "t.event_id=?")
		args = append(args, f.EventID)
	}
	if f.RuleID != 0 {
		conds = append(conds, "t.rule_id=?")
		args = append(args, f.RuleID)
	}
	if f.DeviceID != "" {
		q += " JOIN events e ON e.event_id = t.event_id"
		conds = append(conds, "e.device_id=?")
		args = append(args, f.DeviceID)
	}
	if !f.Start.IsZero() {
		conds = append(conds, "t.created_at>=?")
		args = append(args, f.Start)
	}
	if !f.End.IsZero() {
		conds = append(conds, "t.created_at<=?")
		args = append(args, f.End)
	}
	if len(conds) > 0 {
		q += " WHERE " + conds[0]
		for _, c := range conds[1:] {
			q += " AND " + c
		}
	}
	q += " ORDER BY t.id DESC LIMIT ? OFFSET ?"
	args = append(args, defaultLimit(f.Limit), f.Offset)
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Trace
	for rows.Next() {
		var t domain.Trace
		var createdAt string
		if err := rows.Scan(&t.ID, &t.EventID, &t.RuleID, &t.RuleVersion, &t.Matched, &t.ActionType,
			&t.ActionStatus, &t.Attempt, &t.ErrorMessage, &t.DurationMs, &createdAt); err != nil {
			return nil, err
		}
		t.CreatedAt, _ = parseT(createdAt)
		out = append(out, t)
	}
	return out, rows.Err()
}

// --- DeadLetterStore ---

func (s *DeadLetterStore) Create(ctx context.Context, d *domain.DeadLetter) error {
	const q = `INSERT INTO dead_letters(trace_id, event_id, rule_id, rule_version, action_type, payload, failure_reason, retry_count, next_retry_at, status, created_at, updated_at)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`
	var nextRetryAt any
	if d.NextRetryAt != nil {
		nextRetryAt = fmtT(*d.NextRetryAt)
	}
	res, err := s.db.ExecContext(ctx, q, d.TraceID, d.EventID, d.RuleID, d.RuleVersion, d.ActionType,
		string(d.Payload), d.FailureReason, d.RetryCount, nextRetryAt, d.Status, fmtT(d.CreatedAt), fmtT(d.UpdatedAt))
	if err != nil {
		return fmt.Errorf("create dead letter: %w", err)
	}
	d.ID, _ = res.LastInsertId()
	return nil
}

func (s *DeadLetterStore) GetByID(ctx context.Context, id int64) (*domain.DeadLetter, error) {
	const q = `SELECT id, trace_id, event_id, rule_id, rule_version, action_type, payload, failure_reason, retry_count, next_retry_at, status, created_at, updated_at FROM dead_letters WHERE id=?`
	row := s.db.QueryRowContext(ctx, q, id)
	var d domain.DeadLetter
	var payload, createdAt, updatedAt string
	var nextRetryAt sql.NullString
	if err := row.Scan(&d.ID, &d.TraceID, &d.EventID, &d.RuleID, &d.RuleVersion, &d.ActionType,
		&payload, &d.FailureReason, &d.RetryCount, &nextRetryAt, &d.Status, &createdAt, &updatedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, err
	}
	d.Payload = json.RawMessage(payload)
	if nextRetryAt.Valid && nextRetryAt.String != "" {
		if t, err := parseT(nextRetryAt.String); err == nil {
			d.NextRetryAt = timeToPtr(t)
		}
	}
	d.CreatedAt, _ = parseT(createdAt)
	d.UpdatedAt, _ = parseT(updatedAt)
	return &d, nil
}

func (s *DeadLetterStore) List(ctx context.Context, f domain.DeadLetterFilter) ([]domain.DeadLetter, error) {
	q := `SELECT id, trace_id, event_id, rule_id, rule_version, action_type, payload, failure_reason, retry_count, next_retry_at, status, created_at, updated_at FROM dead_letters`
	var args []any
	if f.Status != "" {
		q += ` WHERE status=?`
		args = append(args, f.Status)
	}
	q += ` ORDER BY id DESC LIMIT ? OFFSET ?`
	args = append(args, defaultLimit(f.Limit), f.Offset)
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.DeadLetter
	for rows.Next() {
		var d domain.DeadLetter
		var payload, createdAt, updatedAt string
		var nextRetryAt sql.NullString
		if err := rows.Scan(&d.ID, &d.TraceID, &d.EventID, &d.RuleID, &d.RuleVersion, &d.ActionType,
			&payload, &d.FailureReason, &d.RetryCount, &nextRetryAt, &d.Status, &createdAt, &updatedAt); err != nil {
			return nil, err
		}
		d.Payload = json.RawMessage(payload)
		if nextRetryAt.Valid && nextRetryAt.String != "" {
			if t, err := parseT(nextRetryAt.String); err == nil {
				d.NextRetryAt = timeToPtr(t)
			}
		}
		d.CreatedAt, _ = parseT(createdAt)
		d.UpdatedAt, _ = parseT(updatedAt)
		out = append(out, d)
	}
	return out, rows.Err()
}

func (s *DeadLetterStore) UpdateStatus(ctx context.Context, id int64, status string) error {
	return s.update(ctx,
		`UPDATE dead_letters SET status=?, updated_at=? WHERE id=?`,
		status, time.Now(), id,
	)
}

// ListDue returns open or retrying dead letters whose next_retry_at is due.
func (s *DeadLetterStore) ListDue(ctx context.Context, now time.Time, limit int) ([]domain.DeadLetter, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	q := `SELECT id, trace_id, event_id, rule_id, rule_version, action_type, payload, failure_reason, retry_count, next_retry_at, status, created_at, updated_at
		FROM dead_letters
		WHERE status IN ('open','retrying')
		  AND (next_retry_at IS NULL OR next_retry_at <= ?)
		ORDER BY id ASC LIMIT ?`
	rows, err := s.db.QueryContext(ctx, q, fmtT(now), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.DeadLetter
	for rows.Next() {
		var d domain.DeadLetter
		var payload, createdAt, updatedAt string
		var nextRetryAt sql.NullString
		if err := rows.Scan(&d.ID, &d.TraceID, &d.EventID, &d.RuleID, &d.RuleVersion, &d.ActionType,
			&payload, &d.FailureReason, &d.RetryCount, &nextRetryAt, &d.Status, &createdAt, &updatedAt); err != nil {
			return nil, err
		}
		d.Payload = json.RawMessage(payload)
		if nextRetryAt.Valid && nextRetryAt.String != "" {
			if t, err := parseT(nextRetryAt.String); err == nil {
				d.NextRetryAt = timeToPtr(t)
			}
		}
		d.CreatedAt, _ = parseT(createdAt)
		d.UpdatedAt, _ = parseT(updatedAt)
		out = append(out, d)
	}
	return out, rows.Err()
}

// UpdateAttempt records the latest retry count, next retry time and status.
func (s *DeadLetterStore) UpdateAttempt(ctx context.Context, id int64, retryCount int, nextRetryAt *time.Time, status string) error {
	var next any
	if nextRetryAt != nil {
		next = fmtT(*nextRetryAt)
	}
	return s.update(ctx,
		`UPDATE dead_letters SET retry_count=?, next_retry_at=?, status=?, updated_at=? WHERE id=?`,
		retryCount, next, status, time.Now(), id,
	)
}

func (s *DeadLetterStore) update(ctx context.Context, query string, args ...any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, query, args...)
	return err
}

// --- helpers ---

func scanEvent(row *sql.Row) (*domain.Event, error) {
	var e domain.Event
	var labels, occurredAt, receivedAt string
	if err := row.Scan(&e.ID, &e.EventID, &e.SourceGatewayID, &e.DeviceID, &e.DeviceType,
		&e.Metric, &e.Value, &e.Unit, &labels, &occurredAt, &receivedAt, &e.Status); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, err
	}
	e.Labels = json.RawMessage(labels)
	e.OccurredAt, _ = parseT(occurredAt)
	e.ReceivedAt, _ = parseT(receivedAt)
	return &e, nil
}

func scanEventRows(rows *sql.Rows) (*domain.Event, error) {
	var e domain.Event
	var labels, occurredAt, receivedAt string
	if err := rows.Scan(&e.ID, &e.EventID, &e.SourceGatewayID, &e.DeviceID, &e.DeviceType,
		&e.Metric, &e.Value, &e.Unit, &labels, &occurredAt, &receivedAt, &e.Status); err != nil {
		return nil, err
	}
	e.Labels = json.RawMessage(labels)
	e.OccurredAt, _ = parseT(occurredAt)
	e.ReceivedAt, _ = parseT(receivedAt)
	return &e, nil
}

func defaultLimit(n int) int {
	if n <= 0 || n > 1000 {
		return 100
	}
	return n
}
