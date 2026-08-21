// Package domain holds core entities, value objects, domain errors and
// repository interfaces shared across all layers.
package domain

import (
	"encoding/json"
	"errors"
	"math"
	"time"
)

// Status values for events, actions, dead letters.
const (
	EventStatusReceived = "received"
	EventStatusAccepted = "accepted"
	EventStatusRouted   = "routed"
	EventStatusRejected = "rejected"

	ActionStatusPending   = "pending"
	ActionStatusSuccess   = "success"
	ActionStatusRetrying  = "retrying"
	ActionStatusFailed    = "failed"
	ActionStatusDeadDraft = "dead_letter"

	DeadLetterStatusOpen     = "open"
	DeadLetterStatusResolved = "resolved"
	DeadLetterStatusRetrying = "retrying"

	RuleStatusDraft    = "draft"
	RuleStatusActive   = "active"
	RuleStatusDisabled = "disabled"
	RuleStatusArchived = "archived"
)

// Action types supported by the engine.
const (
	ActionTypeForward = "forward"
	ActionTypeArchive = "archive"
	ActionTypeAlert   = "alert"
)

// DefaultActionAttemptTimeout bounds action definitions that do not provide an
// explicit timeout.
const DefaultActionAttemptTimeout = 5 * time.Second

// Routing modes.
const (
	RoutingModeShortCircuit = "short_circuit"
	RoutingModeContinue     = "continue"
)

// Audit event types.
const (
	AuditEventCreated  = "event.created"
	AuditRuleCreated   = "rule.created"
	AuditRuleUpdated   = "rule.updated"
	AuditRuleDisabled  = "rule.disabled"
	AuditRulePublished = "rule.published"
	AuditRuleArchived  = "rule.archived"
	AuditRuleImported  = "rule.imported"
	AuditDeadReplayed  = "dead_letter.replayed"
	AuditEventReplayed = "event.replayed"
	AuditEventRerouted = "event.rerouted"
)

// Sentinel domain errors.
var (
	ErrNotFound        = errors.New("not found")
	ErrConflict        = errors.New("conflict")
	ErrValidation      = errors.New("validation failed")
	ErrUnavailable     = errors.New("dependency unavailable")
	ErrInternalFailure = errors.New("internal failure")
)

// Event is an inbound telemetry event.
type Event struct {
	ID              int64           `json:"id"`
	EventID         string          `json:"event_id"`
	SourceGatewayID string          `json:"source_gateway_id"`
	DeviceID        string          `json:"device_id"`
	DeviceType      string          `json:"device_type"`
	Metric          string          `json:"metric"`
	Value           float64         `json:"value"`
	Unit            string          `json:"unit"`
	Labels          json.RawMessage `json:"labels"`
	OccurredAt      time.Time       `json:"occurred_at"`
	ReceivedAt      time.Time       `json:"received_at"`
	Status          string          `json:"status"`
}

// Rule is a configured routing rule.
type Rule struct {
	ID          int64           `json:"id"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Priority    int             `json:"priority"`
	Enabled     bool            `json:"enabled"`
	RoutingMode string          `json:"routing_mode"`
	Match       json.RawMessage `json:"match"`
	Actions     json.RawMessage `json:"actions"`
	Version     int             `json:"version"`
	Status      string          `json:"status"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	ArchivedAt  *time.Time      `json:"archived_at,omitempty"`
}

// RuleHistory is a full snapshot of a rule at a specific version.
type RuleHistory struct {
	ID           int64           `json:"id"`
	RuleID       int64           `json:"rule_id"`
	Version      int             `json:"version"`
	Snapshot     json.RawMessage `json:"snapshot"`
	ChangeReason string          `json:"change_reason"`
	ChangedBy    string          `json:"changed_by"`
	CreatedAt    time.Time       `json:"created_at"`
}

// ActionDef is an embedded action definition inside a rule.
type ActionDef struct {
	Type           string `json:"type"`
	Target         string `json:"target"`
	TimeoutMs      int    `json:"timeout_ms"`
	RetryMax       int    `json:"retry_max"`
	RetryBackoffMs int    `json:"retry_backoff_ms"`
	Enabled        bool   `json:"enabled"`
}

// AttemptTimeout returns the maximum duration available to an action attempt.
// Non-positive values use the service default so every executor receives a
// bounded context.
func (d ActionDef) AttemptTimeout() time.Duration {
	if d.TimeoutMs <= 0 {
		return DefaultActionAttemptTimeout
	}
	return time.Duration(d.TimeoutMs) * time.Millisecond
}

// MatchCondition expresses rule match criteria.
type MatchCondition struct {
	DeviceType string            `json:"device_type,omitempty"`
	Metric     string            `json:"metric,omitempty"`
	MinValue   *float64          `json:"min_value,omitempty"`
	MaxValue   *float64          `json:"max_value,omitempty"`
	Labels     map[string]string `json:"labels,omitempty"`
}

// Trace records one action attempt for a matched rule.
type Trace struct {
	ID           int64     `json:"id"`
	EventID      string    `json:"event_id"`
	RuleID       int64     `json:"rule_id"`
	RuleVersion  int       `json:"rule_version"`
	Matched      bool      `json:"matched"`
	ActionType   string    `json:"action_type"`
	ActionStatus string    `json:"action_status"`
	Attempt      int       `json:"attempt"`
	ErrorMessage string    `json:"error_message"`
	DurationMs   int64     `json:"duration_ms"`
	CreatedAt    time.Time `json:"created_at"`
}

// Alert is a persisted, accepted (non-suppressed) alert from an alert action.
type Alert struct {
	ID        int64           `json:"id"`
	EventID   string          `json:"event_id"`
	DeviceID  string          `json:"device_id"`
	Metric    string          `json:"metric"`
	Value     float64         `json:"value"`
	Unit      string          `json:"unit"`
	Target    string          `json:"target"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"created_at"`
}

// DeadLetter holds a failed action for later replay.
type DeadLetter struct {
	ID            int64           `json:"id"`
	TraceID       int64           `json:"trace_id"`
	EventID       string          `json:"event_id"`
	RuleID        int64           `json:"rule_id"`
	RuleVersion   int             `json:"rule_version"`
	ActionType    string          `json:"action_type"`
	Payload       json.RawMessage `json:"payload"`
	FailureReason string          `json:"failure_reason"`
	RetryCount    int             `json:"retry_count"`
	NextRetryAt   *time.Time      `json:"next_retry_at,omitempty"`
	Status        string          `json:"status"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
}

// FailurePayload is the payload embedded in a dead letter so replay and
// asynchronous retry can reconstruct the exact action and event to re-execute.
type FailurePayload struct {
	Type    string          `json:"type"`
	Target  string          `json:"target"`
	Event   json.RawMessage `json:"event,omitempty"`
	EventID string          `json:"event_id"`
}

// Finite reports whether v is a finite numeric value within [min,max].
func Finite(v float64, min, max float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= min && v <= max
}
