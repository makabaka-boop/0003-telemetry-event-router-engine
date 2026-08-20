package domain

import "context"

// ActionDispatcher receives a completed action attempt for asynchronous
// background retry/dead-letter scheduling. The service submits an attempt; the
// worker drains the queue and performs retries with exponential backoff.
type ActionDispatcher interface {
	// Submit schedules the action attempt for background processing. It is
	// non-blocking and safe to call after the HTTP request has returned.
	Submit(ctx context.Context, t *Trace, d *DeadLetter) error

	// NotifyForwardLeak signals that a forward action completed so tests and
	// operators can drive resource-lifecycle observations.
	NotifyForwardLeak(ctx context.Context, t *Trace) error
}
