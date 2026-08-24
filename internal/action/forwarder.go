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

type forwardContextKey struct{}

type forwardContextState struct {
	request  context.Context
	delivery context.Context
}

// PrepareForwardContext creates the context carrier used by the event routing
// pipeline. The carrier retains the inbound context for repository work and a
// delivery context for outbound HTTP actions.
//
// The delivery context is the inbound request context itself, so an outbound
// forward inherits the caller's deadline and is cancelled only when the
// inbound request completes. Previously a derived deadline context was created
// here and cancelled with defer, which cancelled the delivery context the
// moment PrepareForwardContext returned; the forwarder then received an
// already-cancelled context and the forward failed with "context canceled"
// even though the request budget was still unused.
func PrepareForwardContext(ctx context.Context) context.Context {
	requestCtx := normalizeContext(ctx)
	state := forwardContextState{
		request:  requestCtx,
		delivery: requestCtx,
	}
	return context.WithValue(requestCtx, forwardContextKey{}, state)
}

// RequestContext returns the inbound context retained by a prepared carrier.
// Plain contexts pass through unchanged.
func RequestContext(ctx context.Context) context.Context {
	return readForwardContext(ctx).request
}

// ResolveForwardContext returns the context reserved for outbound delivery.
// Plain contexts pass through unchanged for replay and background execution.
func ResolveForwardContext(ctx context.Context) context.Context {
	return readForwardContext(ctx).delivery
}

func readForwardContext(ctx context.Context) forwardContextState {
	ctx = normalizeContext(ctx)
	if state, ok := ctx.Value(forwardContextKey{}).(forwardContextState); ok {
		return forwardContextState{
			request:  normalizeContext(state.request),
			delivery: normalizeContext(state.delivery),
		}
	}
	return forwardContextState{
		request:  ctx,
		delivery: ctx,
	}
}

func normalizeContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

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

func (f *Forwarder) do(ctx context.Context, def domain.ActionDef, payload []byte) error {
	c := f.Client
	if def.TimeoutMs > 0 {
		c = &http.Client{Timeout: time.Duration(def.TimeoutMs) * time.Millisecond}
	}
	forwardCtx := ResolveForwardContext(ctx)
	req, err := http.NewRequestWithContext(forwardCtx, http.MethodPost, def.Target, bytes.NewReader(payload))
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
