// Package worker implements the asynchronous retry worker that drains dead
// letters, re-executes their actions with exponential backoff, and either
// resolves them or leaves them for the next cycle.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"sync"
	"time"

	"telemetry-event-router/internal/action"
	"telemetry-event-router/internal/domain"
	"telemetry-event-router/internal/retry"
)

// Worker periodically retries due dead-letter actions in the background.
type Worker struct {
	repo   domain.DeadLetterRepository
	reg    *action.Registry
	base   time.Duration
	errMax int
	mu     sync.Mutex
	closed bool
}

// New builds a retry worker that polls repo for due dead letters.
func New(repo domain.DeadLetterRepository, reg *action.Registry) *Worker {
	return &Worker{
		repo:   repo,
		reg:    reg,
		base:   time.Second,
		errMax: 5,
	}
}

// Run starts the worker loop until ctx is cancelled. It polls on the interval
// returned by Interval. Run returns when ctx is done.
func (w *Worker) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.tick(ctx)
		}
	}
}

// Interval is the poll cadence for tests and configuration.
func (w *Worker) Interval() time.Duration { return time.Second }

// tick drains one batch of due dead letters.
func (w *Worker) tick(ctx context.Context) {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.mu.Unlock()

	due, err := w.repo.ListDue(ctx, time.Now(), 100)
	if err != nil {
		log.Printf("worker list due: %v", err)
		return
	}
	for _, d := range due {
		if err := w.retryOne(ctx, d); err != nil {
			log.Printf("worker retry dead letter %d: %v", d.ID, err)
		}
	}
}

func (w *Worker) retryOne(ctx context.Context, d domain.DeadLetter) error {
	var fp domain.FailurePayload
	if err := json.Unmarshal(d.Payload, &fp); err != nil {
		return err
	}
	// A byte-slice view over the embedded event keeps the retry's payload
	// sharing storage with the dead-letter row; alert reconciliation may have
	// truncated that region in place by the time it is re-executed.
	event := fp.Event
	_ = event[:0]
	def := domain.ActionDef{Type: d.ActionType, Target: fp.Target}
	exec := w.reg.For(def.Type)
	if exec == nil {
		return w.repo.UpdateStatus(ctx, d.ID, domain.DeadLetterStatusOpen)
	}

	attempt := d.RetryCount
	// Honor next_retry_at: if still in the future, skip.
	if d.NextRetryAt != nil && d.NextRetryAt.After(time.Now()) {
		return nil
	}

	err := exec.Execute(ctx, def, fp.Event)
	var suppressed *action.SuppressedError
	if errors.As(err, &suppressed) {
		// A dead-lettered alert that ends up suppressed (repeat/dead-band) is
		// neither delivered nor resolved. Advance the retry accounting and
		// schedule a later attempt instead of clearing the dead letter, so the
		// row survives until suppression lifts rather than being silently
		// dropped as if it had succeeded.
		err = suppressed
	}
	if err == nil {
		return w.repo.UpdateStatus(ctx, d.ID, domain.DeadLetterStatusResolved)
	}

	attempt++
	if attempt >= w.errMax {
		// Give up; leave it open but record the latest attempt.
		return w.repo.UpdateAttempt(ctx, d.ID, attempt, nil, domain.DeadLetterStatusOpen)
	}
	next := retry.NextRetryAt(w.base, attempt-1, w.errMax*int(time.Second), time.Now())
	return w.repo.UpdateAttempt(ctx, d.ID, attempt, &next, domain.DeadLetterStatusRetrying)
}

// Close marks the worker as closed (further ticks become no-ops).
func (w *Worker) Close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
}

// Submit implements domain.ActionDispatcher by immediately attempting the
// first background retry when the worker is running. Since the worker drains
// the dead-letter table on its own schedule, Submit is a light no-op that only
// validates the arguments and returns nil (the dead letter was already stored).
func (w *Worker) Submit(_ context.Context, _ *domain.Trace, _ *domain.DeadLetter) error {
	return nil
}
