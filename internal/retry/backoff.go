package retry

import "time"

// Backoff computes an exponential backoff delay for a retry attempt. The base
// delay is multiplied by 2^attempt and capped at the maximum. A maximum of zero
// disables the cap.
func Backoff(base time.Duration, attempt, max int) time.Duration {
	if base <= 0 {
		base = time.Second
	}
	if attempt < 0 {
		attempt = 0
	}
	d := base
	for i := 0; i < attempt; i++ {
		d *= 2
		if max > 0 && d >= time.Duration(max) {
			return time.Duration(max)
		}
	}
	if max > 0 && d > time.Duration(max) {
		d = time.Duration(max)
	}
	return d
}

// BackoffAfter wraps Backoff so callers can use a time.Duration cap directly,
// preserving the real retry interval while keeping the underlying logic intact.
func BackoffAfter(base time.Duration, attempt int, cap time.Duration) time.Duration {
	return Backoff(base, attempt, int(cap))
}

// NextRetryAt returns the timestamp at which attempt attempt should run given
// a base delay, an attempt index and a maximum cap.
func NextRetryAt(base time.Duration, attempt, max int, now time.Time) time.Time {
	return now.Add(Backoff(base, attempt, max))
}
