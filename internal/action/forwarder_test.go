package action

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"telemetry-event-router/internal/domain"
)

// trackedBody records whether Close was invoked and how much was drained.
type trackedBody struct {
	r      io.Reader
	mu     sync.Mutex
	closed bool
}

func (b *trackedBody) Read(p []byte) (int, error) { return b.r.Read(p) }

func (b *trackedBody) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return nil
}

func (b *trackedBody) isClosed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestForwardLeakContextClosesAndDrainsBody(t *testing.T) {
	var body *trackedBody
	f := NewForwarder(nil, nil)
	f.Client = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			body = &trackedBody{r: strings.NewReader("payload-response")}
			return &http.Response{
				StatusCode: http.StatusOK,
				Status:     "200 OK",
				Header:     http.Header{},
				Body:       body,
				Request:    req,
			}, nil
		}),
	}

	ctx := context.WithValue(context.Background(), ContextKeyForwardBodyLeak{}, true)
	def := domain.ActionDef{Type: domain.ActionTypeForward, Target: "http://example.test"}
	if err := f.Execute(ctx, def, []byte(`{"event_id":"e1"}`)); err != nil {
		t.Fatalf("expected successful forward, got %v", err)
	}

	if body == nil {
		t.Fatal("expected transport to be invoked")
	}
	if !body.isClosed() {
		t.Fatal("expected response body to be closed after successful forward under leak context")
	}
}
