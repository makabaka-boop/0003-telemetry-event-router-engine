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
//
// def.AttemptTimeout() bounds a single attempt, not the whole retry run: each
// attempt receives a fresh deadline so that an attempt which exhausts its own
// budget (e.g. a slow first response) does not starve the next retry. The
// caller-supplied ctx still governs the overall operation and is honoured
// during backoff waits, so cancelling it abandons any pending attempt.
func (r *Runner) Do(ctx context.Context, def domain.ActionDef, fn AttemptFunc) error {
	max := def.RetryMax
	if max < 0 {
		max = 0
	}

	base := time.Duration(def.RetryBackoffMs) * time.Millisecond
	timeout := def.AttemptTimeout()

	var lastErr error
	for attempt := 0; attempt <= max; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, timeout)
		err := fn(attemptCtx)
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err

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
