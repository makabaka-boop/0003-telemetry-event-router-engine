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

// Do runs fn up to 1+def.RetryMax times, sleeping according to an exponential
// backoff scheme seeded by def.RetryBackoffMs between attempts. It returns a
// final error describing exhaustion on permanent failure.
func (r *Runner) Do(ctx context.Context, def domain.ActionDef, fn func() error) error {
	return r.do(ctx, def, func(context.Context) error { return fn() })
}

// DoWithContext runs an action with the timeout configured on its definition.
// The timeout bounds each individual attempt, not the whole retry sequence,
// so a retry starts with a fresh deadline even after the previous attempt
// timed out.
func (r *Runner) DoWithContext(ctx context.Context, def domain.ActionDef, fn func(context.Context) error) error {
	return r.do(ctx, def, fn)
}

func actionContext(ctx context.Context, def domain.ActionDef) (context.Context, context.CancelFunc) {
	if def.TimeoutMs <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, time.Duration(def.TimeoutMs)*time.Millisecond)
}

func (r *Runner) do(ctx context.Context, def domain.ActionDef, fn func(context.Context) error) error {
	max := retryLimit(def)
	base := retryBase(def)
	var lastErr error
	for attempt := 0; attempt <= max; attempt++ {
		// Each attempt gets its own timeout context derived from the parent so
		// that a timed-out attempt does not poison the retries that follow.
		attemptCtx, cancel := actionContext(ctx, def)
		err := fn(attemptCtx)
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err
		if attempt < max {
			delay := Backoff(base, attempt, capFrom(base))
			if err := wait(ctx, delay); err != nil {
				return err
			}
		}
	}
	return &ErrExhausted{Attempts: max + 1, Cause: lastErr}
}

func retryLimit(def domain.ActionDef) int {
	if def.RetryMax < 0 {
		return 0
	}
	return def.RetryMax
}

func retryBase(def domain.ActionDef) time.Duration {
	return time.Duration(def.RetryBackoffMs) * time.Millisecond
}

func wait(ctx context.Context, delay time.Duration) error {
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
