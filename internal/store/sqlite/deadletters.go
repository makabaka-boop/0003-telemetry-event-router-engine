package sqlite

import (
	"context"
	"time"

	"telemetry-event-router/internal/domain"
)

// CountStuckRetryingAfter returns the number of dead letters that remain in
// retrying status with an elevated retry count and a due (or unset) next retry
// time, useful for observing stuck retry loops.
func (s *DeadLetterStore) CountStuckRetryingAfter(ctx context.Context, after time.Time) (int, error) {
	q := `SELECT COUNT(*) FROM dead_letters WHERE status=? AND retry_count>=? AND (next_retry_at IS NULL OR next_retry_at <= ?)`
	var n int
	err := s.db.QueryRowContext(ctx, q, domain.DeadLetterStatusRetrying, 5, fmtT(after)).Scan(&n)
	return n, err
}
