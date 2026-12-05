package workers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
)

// rulesCacheKey holds the thresholds a worker last loaded from the database.
const rulesCacheKey = "thresholds:last-loaded"

// thresholdSnapshot is what loadRules reads from the database: the thresholds
// table, and the wards of the patients on wards with rules of their own.
type thresholdSnapshot struct {
	LoadedAt     time.Time         `json:"loaded_at"`
	Rows         []thresholdRow    `json:"rows"`
	PatientWards map[string]string `json:"patient_wards"`
}

// rulesCache keeps the last thresholds loaded from the database in Redis,
// so a worker that starts while the database is down can judge frames by
// them rather than stay down (#84). Every worker saves after each load, so
// the copy is as old as the last load any of them made. It's saved as rows
// and built again on loading (buildRules), so a copy that no longer passes
// the checks, under a shorter WORKERS_WINDOW say, isn't used.
type rulesCache struct {
	rdb interface {
		Get(ctx context.Context, key string) *redis.StringCmd
		Set(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd
	}
}

func (c rulesCache) save(ctx context.Context, s thresholdSnapshot) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return c.rdb.Set(ctx, rulesCacheKey, b, 0).Err()
}

func (c rulesCache) load(ctx context.Context) (thresholdSnapshot, error) {
	var s thresholdSnapshot
	b, err := c.rdb.Get(ctx, rulesCacheKey).Bytes()
	if errors.Is(err, redis.Nil) {
		return s, errors.New("no thresholds cached in Redis")
	}
	if err != nil {
		return s, err
	}
	if err := json.Unmarshal(b, &s); err != nil {
		return s, fmt.Errorf("thresholds cached in Redis: %w", err)
	}
	return s, nil
}

// cachedRules returns a function that builds the rules from the copy load
// returns, and says when that copy was loaded from the database. A copy
// loaded more than maxAge before now is refused: thresholds edited since
// would be silently ignored.
func cachedRules(load func(context.Context) (thresholdSnapshot, error), maxAge time.Duration, now func() time.Time, maxWindow time.Duration, log *slog.Logger) func(context.Context) (*ruleSet, time.Time, error) {
	return func(ctx context.Context) (*ruleSet, time.Time, error) {
		s, err := load(ctx)
		if err != nil {
			return nil, time.Time{}, err
		}
		if age := now().Sub(s.LoadedAt); age > maxAge {
			return nil, time.Time{}, fmt.Errorf("thresholds cached in Redis were loaded %s ago, longer than WORKERS_THRESHOLDS_CACHE_MAX_AGE (%s)", age.Round(time.Second), maxAge)
		}
		rs, err := buildRules(s.Rows, s.PatientWards, maxWindow, log)
		if err != nil {
			return nil, time.Time{}, fmt.Errorf("thresholds cached in Redis: %w", err)
		}
		return rs, s.LoadedAt, nil
	}
}
