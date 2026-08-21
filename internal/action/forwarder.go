package action

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"telemetry-event-router/internal/domain"
)

// Forwarder POSTs a payload to an HTTP target, optionally verifying an HMAC
// signature of the payload and honouring a per-target circuit breaker.
type Forwarder struct {
	Client  *http.Client
	Signer  *Signer
	Breaker *CircuitBreaker
}

// NewForwarder builds a Forwarder with defaults. When signer or breaker are
// nil, signature verification and circuit breaking are disabled respectively.
func NewForwarder(signer *Signer, breaker *CircuitBreaker) *Forwarder {
	return &Forwarder{
		Client:  &http.Client{Timeout: 5 * time.Second},
		Signer:  signer,
		Breaker: breaker,
	}
}

// Execute forwards the payload to def.Target applying the per-action timeout.
func (f *Forwarder) Execute(ctx context.Context, def domain.ActionDef, payload []byte) error {
	executionCtx, cancel := forwardContext(ctx, def.TimeoutMs)
	defer cancel()

	if f.Breaker != nil && !f.Breaker.Allow(def.Target) {
		return fmt.Errorf("forward target %s circuit open", def.Target)
	}
	start := time.Now()
	err := f.do(executionCtx, def, payload)
	if f.Breaker != nil {
		f.Breaker.Record(def.Target, err == nil, time.Since(start))
	}
	return err
}

func (f *Forwarder) do(ctx context.Context, def domain.ActionDef, payload []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, def.Target, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if f.Signer != nil {
		req.Header.Set("X-Signature", f.Signer.Sign(payload))
	}
	resp, err := f.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode >= 400 {
		return fmt.Errorf("forward target returned %d", resp.StatusCode)
	}
	return nil
}

func forwardContext(ctx context.Context, timeoutMs int) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, noCancel
	}
	if timeoutMs <= 0 {
		return ctx, noCancel
	}

	timeout := time.Duration(timeoutMs) * time.Millisecond
	return context.WithTimeout(ctx, timeout)
}

func noCancel() {}
