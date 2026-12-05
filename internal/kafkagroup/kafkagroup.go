// Package kafkagroup holds the Kafka consumer-group setup shared by the
// services that consume in a group (persist and the stream workers on the
// telemetry topic, the alert service on alerts), so they commit, rebalance
// and report lag the same way.
package kafkagroup

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The consumer group's session timeout and heartbeat interval (#14).
const (
	SessionTimeout    = 2 * time.Second
	HeartbeatInterval = 500 * time.Millisecond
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
// can take longer. groupErrors is called each time the client's group
// session fails (it lost its partitions, or couldn't join), so a service can
// count them; nil counts nothing.
//
// A crashed instance's partitions are taken over about 2–2.5 s later, but
// only once every other instance has finished the batch it has in hand: the
// rebalance waits for them, up to the rebalance timeout.
func NewClient(brokers []string, group, topic string, start, reset kgo.Offset, groupErrors func(), opts ...kgo.Opt) (*kgo.Client, error) {
	if groupErrors == nil {
		groupErrors = func() {}
	}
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
		// down cleanly) until then. The default is 45 s; 2 s leaves room for
		// the rebalance in the ≤ 3 s target (#14). The broker refuses less
		// than its group.min.session.timeout.ms (6 s by default), so compose
		// lowers that to 2 s. A stall of over 2 s, a network blip or a broker
		// pause, costs a rebalance; the stalled instance then finishes its
		// batch while the new owner of its partitions processes the same
		// records again.
		kgo.SessionTimeout(SessionTimeout),
		// A third of the session timeout or less, as Kafka advises, so a
		// late heartbeat or two doesn't end the session.
		kgo.HeartbeatInterval(HeartbeatInterval),
		// The default, set here so a library change can't switch to an eager
		// balancer, which revokes every partition on each rebalance rather
		// than only the ones that move. These three apply to the classic
		// group protocol: kgo.ServerSideBalancer (KIP-848) would ignore them
		// for the broker's own settings.
		kgo.Balancers(kgo.CooperativeStickyBalancer()),
		// A fetch waiting on quiet partitions isn't cut short when the client
		// is given more, so a crashed instance's partitions could wait up to
		// the default 5 s for it (#14). 200 ms keeps that within the 3 s target.
		kgo.FetchMaxWait(200 * time.Millisecond),
		kgo.WithHooks(groupErrorHook(groupErrors)),
	}, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	return cl, nil
}

type groupErrorHook func()

func (h groupErrorHook) OnGroupManageError(error) { h() }

// Fatal returns an error if err, from a poll, means the client can never join
// its group, so the service should stop rather than retry forever unnoticed:
// the broker refuses the session timeout. Otherwise it returns nil.
func Fatal(err error) error {
	if errors.Is(err, kerr.InvalidSessionTimeout) {
		return fmt.Errorf("kafka refuses the consumer group's %v session timeout: set the broker's group.min.session.timeout.ms to at most %d (#14): %w", SessionTimeout, SessionTimeout.Milliseconds(), err)
	}
	return nil
}

// MeasureLag calls set with the consumer group's lag every interval until ctx
// is cancelled. Every instance reports the whole group's lag, so with several
// instances read it with max(), not sum(). A measurement with any partition's
// offsets missing calls failed instead and doesn't call set, rather than
// reporting a lag that's too low.
func MeasureLag(ctx context.Context, adm *kadm.Client, group string, interval time.Duration, set func(float64), failed func()) {
	measureLag(ctx, adm, group, interval, nil, set, failed)
}

// MeasureLagFromEnd is MeasureLag for a group that starts a partition with
// no committed offset at its end (#14). kadm counts all of such a
// partition's retained records as lag (end minus log start), though the
// group skips them. So until a commit, a partition's lag is counted from its
// end when first measured, which is where the group started, within an
// interval. A record produced in that first interval isn't counted until a
// commit.
//
// kadm lists an uncommitted partition only while it's assigned in a stable
// group, so a rebalance starts its count over. A record on it that an
// instance took but never committed, before its partition moved, is then
// counted by neither: the next owner starts at the end too, so it's never
// processed (#14's follow-up). If no measurement falls in the rebalance, the
// count keeps it instead, until a later record on that partition is
// committed.
func MeasureLagFromEnd(ctx context.Context, adm *kadm.Client, group string, interval time.Duration, set func(float64), failed func()) {
	measureLag(ctx, adm, group, interval, uncommittedEnds{}, set, failed)
}

func measureLag(ctx context.Context, adm *kadm.Client, group string, interval time.Duration, fromEnd uncommittedEnds, set func(float64), failed func()) {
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
		lags.Each(func(l kadm.DescribedGroupLag) {
			if fromEnd != nil {
				set(float64(fromEnd.total(l.Lag)))
				return
			}
			set(float64(l.Lag.Total()))
		})
	}
}

// uncommittedEnds holds, per topic and partition with no committed offset,
// its end offset when first measured.
type uncommittedEnds map[string]map[int32]int64

// total returns lag's total, counting each partition with no commit from its
// end when first measured rather than from its log start. A partition is
// forgotten once it has a commit or leaves lag.
func (u uncommittedEnds) total(lag kadm.GroupLag) int64 {
	var total int64
	seen := map[string]map[int32]bool{}
	for t, ps := range lag {
		seen[t] = map[int32]bool{}
		for p, l := range ps {
			if l.Commit.At >= 0 {
				total += l.Lag
				continue
			}
			seen[t][p] = true
			if u[t] == nil {
				u[t] = map[int32]int64{}
			}
			start, ok := u[t][p]
			if !ok {
				start = l.End.Offset
				u[t][p] = start
			}
			total += max(0, l.End.Offset-start)
		}
	}
	for t, ps := range u {
		for p := range ps {
			if !seen[t][p] {
				delete(ps, p)
			}
		}
		if len(ps) == 0 {
			delete(u, t)
		}
	}
	return total
}
