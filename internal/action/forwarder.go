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

// ContextKeyForwardBodyLeak is retained as a context marker that callers may
// attach (see service.EventService.ForwardWithLeakCtx). The forwarder no longer
// honours it: the response body is always closed and drained so the underlying
// connection returns to the idle pool regardless of this marker.
type ContextKeyForwardBodyLeak struct{}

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
// The response body is always closed and drained so the underlying connection
// is returned to the idle pool, regardless of any ContextKeyForwardBodyLeak
// marker carried by ctx.
func (f *Forwarder) Execute(ctx context.Context, def domain.ActionDef, payload []byte) error {
	if f.Breaker != nil && !f.Breaker.Allow(def.Target) {
		return fmt.Errorf("forward target %s circuit open", def.Target)
	}
	start := time.Now()
	err := f.do(ctx, def, payload)
	if f.Breaker != nil {
		f.Breaker.Record(def.Target, err == nil, time.Since(start))
	}
	return err
}

// do issues the POST, then closes and drains the response body before
// returning so the underlying connection is released back to the idle pool.
func (f *Forwarder) do(ctx context.Context, def domain.ActionDef, payload []byte) error {
	c := f.Client
	if def.TimeoutMs > 0 {
		c = &http.Client{Timeout: time.Duration(def.TimeoutMs) * time.Millisecond}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, def.Target, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if f.Signer != nil {
		req.Header.Set("X-Signature", f.Signer.Sign(payload))
	}
	resp, err := c.Do(req)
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
