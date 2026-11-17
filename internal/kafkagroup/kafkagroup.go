// Package kafkagroup holds the Kafka consumer-group setup shared by the
// services that consume the telemetry topic (persist and the stream workers),
// so they commit, rebalance and report lag the same way.
package kafkagroup

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// NewClient returns a Kafka client in the consumer group, consuming topic and
// starting at start if the group has no committed offsets. reset is where to
// resume when the broker lost data at a point the client can't locate (see
// kgo.ConsumeResetOffset); a committed offset that fell below the log start
// always resumes at the oldest record still there. Offsets are
// committed only by the caller, after a batch is processed (at-least-once),
// and partitions aren't reassigned while a batch is in flight, so a rebalance
// can't commit records that weren't processed. Every poll blocks rebalancing
// until the caller calls AllowRebalance, which it must also do before closing
// the client, or leaving the group hangs. opts are added to the client's
// options, e.g. a longer kgo.RebalanceTimeout for a consumer whose batches
// can take longer.
func NewClient(brokers []string, group, topic string, start, reset kgo.Offset, opts ...kgo.Opt) (*kgo.Client, error) {
	cl, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeStartOffset(start),
		kgo.ConsumeResetOffset(reset),
		// After an instance crashes, its partitions wait this long before
		// another instance takes them, and a new instance can't join (or shut
		// down cleanly) until then. The default is 45 s; #14 tunes this for
		// the ≤ 3 s rebalance target.
		kgo.SessionTimeout(10 * time.Second),
	}, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	return cl, nil
}

// MeasureLag calls set with the consumer group's lag every interval until ctx
// is cancelled. Every instance reports the whole group's lag, so with several
// instances read it with max(), not sum(). A measurement with any partition's
// offsets missing calls failed instead and doesn't call set, rather than
// reporting a lag that's too low.
func MeasureLag(ctx context.Context, adm *kadm.Client, group string, interval time.Duration, set func(float64), failed func()) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		lagCtx, cancel := context.WithTimeout(ctx, interval)
		lags, err := adm.Lag(lagCtx, group)
		cancel()
		partial := false
		lags.Each(func(l kadm.DescribedGroupLag) {
			for _, partitions := range l.Lag {
				for _, p := range partitions {
					if p.Err != nil {
						partial = true
					}
				}
			}
		})
		if err != nil || lags.Error() != nil || partial {
			if ctx.Err() == nil {
				failed()
			}
			continue
		}
		lags.Each(func(l kadm.DescribedGroupLag) { set(float64(l.Lag.Total())) })
	}
}
