package alerts

import (
	"context"
	"log/slog"
	"time"
)

// purgeInterval is how often stale FCM tokens are deleted (#42).
const purgeInterval = time.Hour

// tokenPurger deletes the tokens recipients no longer uses.
type tokenPurger interface {
	Purge(ctx context.Context) (int64, error)
}

// purgeStaleTokens deletes stale tokens at once, then every interval until
// ctx is cancelled. A failed purge is counted and logged, and tried again at
// the next interval: nothing waits on it. Every instance purges; the deletes
// are idempotent, so running them twice costs only a query.
func purgeStaleTokens(ctx context.Context, p tokenPurger, interval time.Duration, m *metrics, log *slog.Logger) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		purgeCtx, cancel := context.WithTimeout(ctx, stepTimeout)
		n, err := p.Purge(purgeCtx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			m.stepErrors.WithLabelValues("token purge").Inc()
			log.Warn("token purge failed; trying again later", slog.Any("error", err), slog.Duration("in", interval))
		} else {
			m.tokensPurged.Add(float64(n))
			if n > 0 {
				log.Info("stale registrations purged", slog.Int64("purged", n))
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
