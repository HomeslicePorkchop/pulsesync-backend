package workers

import (
	"errors"
	"fmt"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// replyError is a Redis error reply, as go-redis returns them.
type replyError string

func (e replyError) Error() string { return string(e) }
func (replyError) RedisError()     {}

// TestRedisRejectionsCountedApart checks out-of-memory and wrong-type
// replies, which retrying won't get past, are counted apart (#84), even
// wrapped and from a script.
func TestRedisRejectionsCountedApart(t *testing.T) {
	m := newMetrics()
	if got := testutil.CollectAndCount(m.redisRejected, "workers_redis_rejected_total"); got != 2 {
		t.Fatalf("workers_redis_rejected_total has %d series before any error, want 2 (oom, wrongtype)", got)
	}
	for _, err := range []error{
		fmt.Errorf("window: %w", replyError("OOM command not allowed when used memory > 'maxmemory'.")),
		replyError("WRONGTYPE Operation against a key holding the wrong kind of value script: abc, on @user_script:1."),
		replyError("WRONGTYPE Operation against a key holding the wrong kind of value"),
		replyError("LOADING Redis is loading the dataset in memory"),
		errors.New("OOM but not from Redis"),
		errors.New("dial tcp: connection refused"),
	} {
		m.redisFailed(err)
	}
	if got := testutil.ToFloat64(m.redisErrors); got != 6 {
		t.Errorf("workers_redis_errors_total = %v, want 6", got)
	}
	for reply, want := range map[string]float64{replyOOM: 1, replyWrongType: 2} {
		if got := testutil.ToFloat64(m.redisRejected.WithLabelValues(reply)); got != want {
			t.Errorf("workers_redis_rejected_total{reply=%q} = %v, want %v", reply, got, want)
		}
	}
}
