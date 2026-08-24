package action

import (
	"sync"
	"time"
)

// State is the circuit breaker state.
type State int

// Circuit breaker states.
const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

// CircuitBreaker tracks per-target failure rates and opens a circuit after a
// threshold of consecutive failures, entering half-open after a cooldown.
type CircuitBreaker struct {
	mu            sync.Mutex
	failThreshold int
	cooldown      time.Duration
	targets       map[string]*breakerState
}

type breakerState struct {
	state       State
	consecutive int
	openedAt    time.Time
	lastAttempt time.Time
}

// NewCircuitBreaker builds a breaker that opens after failThreshold
// consecutive failures and half-opens after cooldown.
func NewCircuitBreaker(failThreshold int, cooldown time.Duration) *CircuitBreaker {
	if failThreshold <= 0 {
		failThreshold = 5
	}
	if cooldown <= 0 {
		cooldown = 30 * time.Second
	}
	return &CircuitBreaker{
		failThreshold: failThreshold,
		cooldown:      cooldown,
		targets:       make(map[string]*breakerState),
	}
}

// Allow reports whether a request may be attempted for target.
func (b *CircuitBreaker) Allow(target string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.targets[target]
	if st == nil || st.state == StateClosed {
		return true
	}
	if st.state == StateOpen {
		if time.Since(st.openedAt) >= b.cooldown {
			st.state = StateHalfOpen
			return true
		}
		return false
	}
	// Half-open: allow exactly one probe at a time.
	if time.Since(st.lastAttempt) >= time.Second {
		st.lastAttempt = time.Now()
		return true
	}
	return false
}

// Record updates the breaker with the result of a request to target.
func (b *CircuitBreaker) Record(target string, success bool, _ time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.targets[target]
	if st == nil {
		st = &breakerState{state: StateClosed}
		b.targets[target] = st
	}
	if success {
		st.consecutive = 0
		if st.state == StateHalfOpen {
			st.state = StateClosed
		}
		return
	}
	st.consecutive++
	if st.state == StateHalfOpen || st.consecutive >= b.failThreshold {
		st.state = StateOpen
		st.openedAt = time.Now()
	}
	st.lastAttempt = time.Now()
}
