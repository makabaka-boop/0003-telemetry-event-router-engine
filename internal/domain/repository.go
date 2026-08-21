// Package domain repository interfaces.
package domain

import (
	"context"
	"encoding/json"
	"time"
)

// EventFilter narrows event listings.
type EventFilter struct {
	DeviceID string
	Start    time.Time
	End      time.Time
	Limit    int
	Offset   int
}

// TraceFilter narrows trace listings.
type TraceFilter struct {
	EventID  string
	RuleID   int64
	DeviceID string
	Start    time.Time
	End      time.Time
	Limit    int
	Offset   int
}

// DeadLetterFilter narrows dead letter listings.
type DeadLetterFilter struct {
	Status string
	Limit  int
	Offset int
}

// EventRepository persists events.
type EventRepository interface {
	Create(ctx context.Context, e *Event) error
	GetByEventID(ctx context.Context, eventID string) (*Event, error)
	GetByID(ctx context.Context, id int64) (*Event, error)
	List(ctx context.Context, f EventFilter) ([]Event, error)
	UpdateStatus(ctx context.Context, id int64, status string) error
}

// RuleRepository persists rules and their history.
type RuleRepository interface {
	Create(ctx context.Context, r *Rule) error
	Update(ctx context.Context, r *Rule) error
	GetByID(ctx context.Context, id int64) (*Rule, error)
	List(ctx context.Context) ([]Rule, error)
	AddHistory(ctx context.Context, h *RuleHistory) error
	ListHistory(ctx context.Context, ruleID int64) ([]RuleHistory, error)
}

// TraceRepository persists execution traces.
type TraceRepository interface {
	Create(ctx context.Context, t *Trace) error
	List(ctx context.Context, f TraceFilter) ([]Trace, error)
}

// DeadLetterRepository persists dead letters.
type DeadLetterRepository interface {
	Create(ctx context.Context, d *DeadLetter) error
	GetByID(ctx context.Context, id int64) (*DeadLetter, error)
	List(ctx context.Context, f DeadLetterFilter) ([]DeadLetter, error)
	UpdateStatus(ctx context.Context, id int64, status string) error
	// ListDue returns open dead letters whose next_retry_at is due (or unset).
	ListDue(ctx context.Context, now time.Time, limit int) ([]DeadLetter, error)
	// UpdateAttempt records the latest retry count and next retry time.
	UpdateAttempt(ctx context.Context, id int64, retryCount int, nextRetryAt *time.Time, status string) error
}

// ArchiveRecord is a persisted copy of an archived action payload.
type ArchiveRecord struct {
	ID        int64           `json:"id"`
	EventID   string          `json:"event_id"`
	Target    string          `json:"target"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"created_at"`
}

// ArchiveBatch carries archive records across the repository boundary.
// List metadata stays internal to the read path and is not part of the
// externally serialized archive representation.
type ArchiveBatch struct {
	Records []ArchiveRecord
	Limit   int
	Offset  int
}

// NewArchiveBatch initializes an archive result with the requested window.
func NewArchiveBatch(limit, offset int) ArchiveBatch {
	return ArchiveBatch{
		Records: make([]ArchiveRecord, 0, limit),
		Limit:   limit,
		Offset:  offset,
	}
}

// ArchiveFilter narrows archive record listings.
type ArchiveFilter struct {
	EventID string
	Target  string
	Start   time.Time
	End     time.Time
	Limit   int
	Offset  int
}

// ArchiveRepository persists archive payloads produced by archive actions.
type ArchiveRepository interface {
	Create(ctx context.Context, a *ArchiveRecord) error
	List(ctx context.Context, f ArchiveFilter) (ArchiveBatch, error)
}

// AuditEvent is a single entry in the audit log.
type AuditEvent struct {
	ID         int64     `json:"id"`
	EventType  string    `json:"event_type"`
	EntityType string    `json:"entity_type"`
	EntityID   string    `json:"entity_id"`
	Actor      string    `json:"actor"`
	Metadata   string    `json:"metadata"`
	CreatedAt  time.Time `json:"created_at"`
}

// AuditFilter narrows audit log listings.
type AuditFilter struct {
	EventType  string
	EntityType string
	EntityID   string
	Start      time.Time
	End        time.Time
	Limit      int
	Offset     int
}

// AuditRepository appends and queries audit log entries.
type AuditRepository interface {
	Create(ctx context.Context, a *AuditEvent) error
	List(ctx context.Context, f AuditFilter) ([]AuditEvent, error)
}

// AlertFilter narrows alert listings.
type AlertFilter struct {
	DeviceID string
	Metric   string
	Target   string
	Limit    int
	Offset   int
}

// AlertRepository persists accepted alerts for the alert center.
type AlertRepository interface {
	Create(ctx context.Context, a *Alert) error
	List(ctx context.Context, f AlertFilter) ([]Alert, error)
}
