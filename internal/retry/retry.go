// Package retry implements synchronous retry with backoff and dead-letter
// recording after retries are exhausted.
package retry

import (
	"context"
	"time"

	"telemetry-event-router/internal/domain"
)

// ErrExhausted is returned when all retry attempts fail.
type ErrExhausted struct {
	Attempts int
	Cause    error
}

func (e *ErrExhausted) Error() string { return "retries exhausted: " + e.Cause.Error() }

// Runner executes a function with retries according to an ActionDef policy.
type Runner struct{}

// AttemptFunc performs one action attempt using the context assigned by Runner.
type AttemptFunc func(context.Context) error

// NewRunner creates a Runner.
func NewRunner() *Runner { return &Runner{} }

// Do runs fn up to 1+def.RetryMax times, sleeping according to an exponential
// backoff scheme seeded by def.RetryBackoffMs between attempts. It returns a
// final error describing exhaustion on permanent failure.
func (r *Runner) Do(ctx context.Context, def domain.ActionDef, fn AttemptFunc) error {
	if ctx == nil {
		ctx = context.Background()
	}

	max := def.RetryMax
	if max < 0 {
		max = 0
	}
	base := time.Duration(def.RetryBackoffMs) * time.Millisecond

	// Each attempt gets a fresh attempt context so that a deadline hit on one
	// attempt does not poison the next: reusing a single timed context would
	// leave every subsequent attempt running against an already-cancelled
	// context, making recoverable forwards fail before they can even issue a
	// request.
	var lastErr error
	for attempt := 0; attempt <= max; attempt++ {
		attemptCtx, cancelAttempt := newAttemptContext(ctx, def.TimeoutMs)
		err := fn(attemptCtx)
		cancelAttempt()
		if err == nil {
			return nil
		}
		lastErr = err

		if attempt >= max {
			continue
		}

		delay := Backoff(base, attempt, capFrom(base))
		if err := waitForRetry(ctx, delay); err != nil {
			return err
		}
	}
	return &ErrExhausted{Attempts: max + 1, Cause: lastErr}
}

func newAttemptContext(ctx context.Context, timeoutMs int) (context.Context, context.CancelFunc) {
	if timeoutMs <= 0 {
		return context.WithCancel(ctx)
	}

	timeout := time.Duration(timeoutMs) * time.Millisecond
	return context.WithTimeout(ctx, timeout)
}

func waitForRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// capFrom derives a sensible maximum backoff cap from the base delay so that
// exponential growth does not become unbounded during a single synchronous run.
func capFrom(base time.Duration) int {
	if base <= 0 {
		return int(time.Second)
	}
	cap := base * 8
	if cap > time.Minute {
		cap = time.Minute
	}
	return int(cap)
}
