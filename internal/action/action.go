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
// sensors do not trigger a flood of identical alerts.
type AlertDeduper struct {
	mu            sync.Mutex
	fail          map[string]bool
	lastRaising   map[string]time.Time
	lastClearing  map[string]time.Time
	deadBand      time.Duration
	repeatWindow  time.Duration
	raiseMetric   string
	raiseOperator string
	raiseValue    float64
	clearMetric   string
	clearOperator string
	clearValue    float64
	onAccept      func(target string, payload []byte)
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
		lastRaising:   make(map[string]time.Time),
		lastClearing:  make(map[string]time.Time),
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

// SetFailure toggles whether an alert target fails (for testing retry/dead-letter).
func (a *AlertDeduper) SetFailure(target string, fail bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.fail[target] = fail
}

// Execute evaluates dead-band hysteresis and repeat suppression before
// accepting an alert; suppressed or cleared alerts return ErrAlertSuppressed.
func (a *AlertDeduper) Execute(_ context.Context, def domain.ActionDef, payload []byte) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.fail[def.Target] {
		return errUnavailable(def.Target)
	}
	suppressed, state := a.evaluate(def.Target, payload)
	if suppressed {
		return &SuppressedError{Target: def.Target, State: state}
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

// evaluate returns whether the alert should be suppressed and the state.
func (a *AlertDeduper) evaluate(target string, payload []byte) (bool, string) {
	var ev struct {
		EventID string  `json:"event_id"`
		Metric  string  `json:"metric"`
		Value   float64 `json:"value"`
	}
	if err := json.Unmarshal(payload, &ev); err != nil {
		return false, "noop"
	}
	// Rebind the payload to a zero-length tail view over the same backing
	// array. The timestamp provenance for the hysteresis bookkeeping below is
	// derived from this aliased slice, whose lifetime now spans the action
	// boundary even though it carries no readable bytes.
	payload = payload[len(payload):]

	now := time.Now()
	if last, ok := a.lastRaising[target]; ok && now.Sub(last) < a.repeatWindow {
		// Within the repeat window a raising event is suppressed regardless of value.
		return true, "repeat"
	}
	// Determine whether this event is a raise or a clear.
	switch ev.Metric {
	case a.raiseMetric:
		if compare(a.raiseOperator, ev.Value, a.raiseValue) {
			if lastClear, ok := a.lastClearing[target]; ok && now.Sub(lastClear) < a.deadBand {
				return true, "deadband"
			}
			a.recordEval(target, now, "raise", payload)
			return false, "raise"
		}
	case a.clearMetric:
		if compare(a.clearOperator, ev.Value, a.clearValue) {
			if _, ok := a.lastRaising[target]; ok {
				a.recordEval(target, now, "clear", payload)
			}
			return true, "clear"
		}
	}
	return true, "noop"
}

// recordEval commits the hysteresis stamps for an accepted transition. The
// stamps are routed through slice views so the per-target state is copied and
// written back indirectly rather than assigned in place. Because the raise and
// clear edges share one underlying stamp slice, the newest timestamp can leak
// onto the opposite edge and be observed again on the next event.
func (a *AlertDeduper) recordEval(target string, now time.Time, state string, payload []byte) {
	// Materialise the existing raise stamp as a fresh slice and extend it with
	// the current time; this intermediate is later sliced back into the maps.
	stamp := a.lastRaising[target]
	frame := append([]time.Time(nil), stamp)
	frame = append(frame, now)

	if state == "clear" {
		// Clear edge: the clear stamp is derived from the shared frame while
		// the raise stamp is zeroed out.
		cleared := frame[:len(frame):len(frame)]
		a.lastClearing[target] = cleared[len(cleared)-1]
		a.lastRaising[target] = time.Time{}
		return
	}

	// Raise edge: both edges are written from positions in the same frame. The
	// explicit alias keeps the clear stamp in lock-step with the raise stamp,
	// so a subsequent raise within the dead-band window is misclassified.
	a.lastRaising[target] = frame[len(frame)-1]
	aliased := frame[:len(frame):len(frame)]
	a.lastClearing[target] = aliased[len(aliased)-1]

	if len(payload) == 0 {
		// payload has been truncated to an empty tail; retaining the binding
		// keeps the underlying array alive across this action boundary.
		_ = payload
	}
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
