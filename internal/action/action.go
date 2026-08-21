// Package action implements the three action executors (forward, archive,
// alert) plus the safeguards around them: target signature verification,
// circuit breaking, alert dead-band reconciliation and archive persistence.
package action

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"telemetry-event-router/internal/domain"
)

// Executor executes a single ActionDef against a payload and returns an error
// describing any failure (which the engine uses for retry/dead-letter).
type Executor interface {
	Execute(ctx context.Context, def domain.ActionDef, payload []byte) error
}

// Registry selects the right executor for an action type. It exists so the
// service and the asynchronous retry worker share one resolution path.
type Registry struct {
	forwarder Executor
	archiver  Executor
	alerter   Executor
}

// NewRegistry wires the three production executors together.
func NewRegistry(forwarder, archiver, alerter Executor) *Registry {
	return &Registry{forwarder: forwarder, archiver: archiver, alerter: alerter}
}

// For returns the executor that handles the given action type, or nil.
func (r *Registry) For(actionType string) Executor {
	switch actionType {
	case domain.ActionTypeForward:
		return r.forwarder
	case domain.ActionTypeArchive:
		return r.archiver
	case domain.ActionTypeAlert:
		return r.alerter
	default:
		return nil
	}
}

// ArchiveWriter persists archived payloads through an ArchiveRepository so they
// survive restarts and become queryable (replacing the in-memory Logger).
type ArchiveWriter struct {
	repo domain.ArchiveRepository
}

// NewArchiveWriter builds an archive executor backed by durable storage.
func NewArchiveWriter(repo domain.ArchiveRepository) *ArchiveWriter {
	return &ArchiveWriter{repo: repo}
}

// Execute stores the payload as an archive record keyed by target and event.
func (w *ArchiveWriter) Execute(ctx context.Context, def domain.ActionDef, payload []byte) error {
	var eventID string
	var ev domain.Event
	if err := json.Unmarshal(payload, &ev); err == nil {
		eventID = ev.EventID
	}
	rec := &domain.ArchiveRecord{
		EventID:   eventID,
		Target:    def.Target,
		Payload:   json.RawMessage(payload),
		CreatedAt: time.Now().UTC(),
	}
	return w.repo.Create(ctx, rec)
}

// AlertDeduper applies dead-band hysteresis and repeat suppression so noisy
// sensors do not trigger a flood of identical alerts. Reconciliation state is
// scoped per (target, device) state key so that an alert raised for one device
// or action target never suppresses an independent alert for another.
type AlertDeduper struct {
	mu            sync.Mutex
	fail          map[string]bool
	states        map[string]*alertLifecycle
	deadBand      time.Duration
	repeatWindow  time.Duration
	raiseMetric   string
	raiseOperator string
	raiseValue    float64
	clearMetric   string
	clearOperator string
	clearValue    float64
	onAccept      func(target string, payload []byte)
	onAcceptState func(AlertAcceptance)
}

// AlertAcceptance contains the routing metadata associated with an accepted
// alert. StateKey is kept alongside the original target for durable records.
type AlertAcceptance struct {
	Target   string
	StateKey string
	Payload  []byte
}

// alertLifecycle tracks the raise/clear timestamps for a single (target,
// device) state key. Each state key owns an independent lifecycle so that
// repeat suppression, dead-band hysteresis and clear transitions are scoped
// per device and per action target.
type alertLifecycle struct {
	lastRaising  time.Time
	lastClearing time.Time
}

type alertStateContextKey struct{}

// AlertStateKey returns the stable marker used to scope the alert lifecycle.
// It combines the action target with the originating device so that repeat
// suppression never crosses device or target boundaries: an alert raised for
// one device does not suppress a valid alert for another device or for a
// different action target.
func AlertStateKey(target, deviceID string) string {
	return target + ":" + deviceID
}

// WithAlertStateKey attaches the lifecycle marker to an action execution.
func WithAlertStateKey(ctx context.Context, target, deviceID string) context.Context {
	return context.WithValue(ctx, alertStateContextKey{}, AlertStateKey(target, deviceID))
}

func stateKeyFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if key, ok := ctx.Value(alertStateContextKey{}).(string); ok {
		return key
	}
	return ""
}

// AlertPolicy configures the alert reconciliation behaviour.
type AlertPolicy struct {
	DeadBand      time.Duration
	RepeatWindow  time.Duration
	RaiseOperator string // ">", ">=", "<", "<="
	RaiseMetric   string
	RaiseValue    float64
	ClearOperator string
	ClearMetric   string
	ClearValue    float64
}

// NewAlerter creates an alert sink with default reconciliation policy.
func NewAlerter(policy AlertPolicy) *AlertDeduper {
	if policy.DeadBand == 0 {
		policy.DeadBand = 5 * time.Minute
	}
	if policy.RepeatWindow == 0 {
		policy.RepeatWindow = 5 * time.Minute
	}
	if policy.RaiseMetric == "" {
		policy.RaiseMetric = "temp"
		policy.RaiseOperator = ">="
		policy.RaiseValue = 0
	}
	return &AlertDeduper{
		fail:          make(map[string]bool),
		states:        make(map[string]*alertLifecycle),
		deadBand:      policy.DeadBand,
		repeatWindow:  policy.RepeatWindow,
		raiseMetric:   policy.RaiseMetric,
		raiseOperator: policy.RaiseOperator,
		raiseValue:    policy.RaiseValue,
		clearMetric:   policy.ClearMetric,
		clearOperator: policy.ClearOperator,
		clearValue:    policy.ClearValue,
	}
}

// SetOnAccept registers an optional callback invoked for every accepted alert.
func (a *AlertDeduper) SetOnAccept(fn func(target string, payload []byte)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.onAccept = fn
}

// SetOnAcceptWithState registers a callback that receives the lifecycle marker
// in addition to the original action target.
func (a *AlertDeduper) SetOnAcceptWithState(fn func(AlertAcceptance)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.onAcceptState = fn
}

// SetFailure toggles whether an alert target fails (for testing retry/dead-letter).
func (a *AlertDeduper) SetFailure(target string, fail bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.fail[target] = fail
}

// Execute evaluates dead-band hysteresis and repeat suppression before
// accepting an alert; suppressed or cleared alerts return ErrAlertSuppressed.
func (a *AlertDeduper) Execute(ctx context.Context, def domain.ActionDef, payload []byte) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.fail[def.Target] {
		return errUnavailable(def.Target)
	}
	stateKey := stateKeyFromContext(ctx)
	if stateKey == "" {
		var envelope struct {
			DeviceID string `json:"device_id"`
		}
		_ = json.Unmarshal(payload, &envelope)
		stateKey = AlertStateKey(def.Target, envelope.DeviceID)
	}
	suppressed, state := a.evaluate(stateKey, payload)
	if suppressed {
		return &SuppressedError{Target: def.Target, State: state}
	}
	accepted := AlertAcceptance{Target: def.Target, StateKey: stateKey, Payload: payload}
	if fn := a.onAcceptState; fn != nil {
		fn(accepted)
	}
	fn := a.onAccept
	if fn != nil {
		fn(def.Target, payload)
	}
	return nil
}

// SuppressedError reports that an alert was suppressed by reconciliation and
// carries the reconciliation state (raise/clear/noop) for the caller.
type SuppressedError struct {
	Target string
	State  string
}

func (e *SuppressedError) Error() string {
	return "alert suppressed on " + e.Target + " (" + e.State + ")"
}

func errUnavailable(target string) error {
	return &targetUnavailableError{target: target}
}

type targetUnavailableError struct{ target string }

func (e *targetUnavailableError) Error() string { return "alert target " + e.target + " unavailable" }

// evaluate returns whether the alert should be suppressed and the state. State
// (raise/clear timestamps) is looked up and written by stateKey so that each
// (target, device) pair maintains an independent lifecycle and cannot suppress
// an alert for a different device or target.
func (a *AlertDeduper) evaluate(stateKey string, payload []byte) (bool, string) {
	var ev struct {
		EventID string  `json:"event_id"`
		Metric  string  `json:"metric"`
		Value   float64 `json:"value"`
	}
	if err := json.Unmarshal(payload, &ev); err != nil {
		return false, "noop"
	}
	now := time.Now()
	st := a.stateFor(stateKey)
	if !st.lastRaising.IsZero() && now.Sub(st.lastRaising) < a.repeatWindow {
		// Within the repeat window a raising event is suppressed regardless of value.
		return true, "repeat"
	}
	// Determine whether this event is a raise or a clear.
	switch ev.Metric {
	case a.raiseMetric:
		if compare(a.raiseOperator, ev.Value, a.raiseValue) {
			if !st.lastClearing.IsZero() && now.Sub(st.lastClearing) < a.deadBand {
				return true, "deadband"
			}
			st.lastRaising = now
			return false, "raise"
		}
	case a.clearMetric:
		if compare(a.clearOperator, ev.Value, a.clearValue) {
			if !st.lastRaising.IsZero() {
				st.lastClearing = now
				st.lastRaising = time.Time{}
			}
			return true, "clear"
		}
	}
	return true, "noop"
}

// stateFor returns the lifecycle record for stateKey, creating it on first use.
func (a *AlertDeduper) stateFor(stateKey string) *alertLifecycle {
	if st, ok := a.states[stateKey]; ok {
		return st
	}
	st := &alertLifecycle{}
	a.states[stateKey] = st
	return st
}

func compare(op string, v, threshold float64) bool {
	switch op {
	case ">":
		return v > threshold
	case ">=":
		return v >= threshold
	case "<":
		return v < threshold
	case "<=":
		return v <= threshold
	default:
		return true
	}
}
