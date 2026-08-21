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

// NewRunner creates a Runner.
func NewRunner() *Runner { return &Runner{} }

// AttemptFunc executes one action attempt using the supplied deadline.
type AttemptFunc func(context.Context) error

// Do runs fn up to 1+def.RetryMax times, sleeping according to an exponential
// backoff scheme seeded by def.RetryBackoffMs between attempts. It returns a
// final error describing exhaustion on permanent failure.
func (r *Runner) Do(ctx context.Context, def domain.ActionDef, fn AttemptFunc) error {
	max := def.RetryMax
	if max < 0 {
		max = 0
	}

	base := time.Duration(def.RetryBackoffMs) * time.Millisecond
	attemptCtx, cancel := context.WithTimeout(ctx, def.AttemptTimeout())
	defer cancel()

	var lastErr error
	for attempt := 0; attempt <= max; attempt++ {
		if err := fn(attemptCtx); err == nil {
			return nil
		} else {
			lastErr = err
		}

		if attempt == max {
			break
		}
		delay := Backoff(base, attempt, capFrom(base))
		if err := wait(ctx, delay); err != nil {
			return err
		}
	}
	return &ErrExhausted{Attempts: max + 1, Cause: lastErr}
}

// wait pauses between attempts while allowing the caller to abandon the
// retry operation.
func wait(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}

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
