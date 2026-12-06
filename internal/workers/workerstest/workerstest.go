// Package workerstest removes the heartbeat state that integration tests'
// frames leave with the stack's running workers (#106).
package workerstest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkaauth/kafkaauthtest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/redisconn/redisconntest"
)

// The workers' names, which this package can't import from them: their own
// tests use it. Keep in step with workers.Topic, devicesKey and deviceKey;
// the workers' TestIntegrationForgetDevices checks them.
const (
	telemetryTopic = "telemetry"
	devicesKey     = "device-heartbeats"
)

func deviceKey(deviceID string) string { return "device:{" + deviceID + "}" }

const (
	// catchUpTimeout is how long ForgetDevices waits for the workers to
	// consume the frames produced during the test.
	catchUpTimeout = 30 * time.Second
	// stepTimeout bounds each other call to Kafka or Redis.
	stepTimeout = 10 * time.Second
)

// ForgetDevices removes the stack's heartbeat state for devices when t ends.
// The running workers track every device they get a frame from, so a device
// a test sends frames as is flagged disconnected 5 s after its last one and
// alerts again every 5 minutes for a day. First it waits for the workers'
// consumer group to commit every telemetry frame produced since this call,
// which they do only after recording the frames, so none of the test's
// frames recreates the state afterwards. If the group has no members, there
// are no workers to wait for.
//
// Call it after registering any other cleanup of the workers' state for the
// test, so that cleanup runs once they've caught up too. A simulated device
// a test sends as is reset as well: if a simulator is sending as it, its
// next frame starts it afresh.
//
// env is the parsed infra/.env, for the Redis and Kafka passwords;
// WORKERS_TEST_REDIS_ADDR (both Redis servers, either of which may be the
// primary) and KAFKA_TEST_BROKERS, which `make test-integration` sets, say
// where they are. Without them the state is left, and logged.
func ForgetDevices(t testing.TB, env map[string]string, devices ...string) {
	t.Helper()
	setting := func(k, def string) string {
		if v, ok := os.LookupEnv(k); ok {
			return v
		}
		if v := env[k]; v != "" {
			return v
		}
		return def
	}
	redisAddr, brokers := os.Getenv("WORKERS_TEST_REDIS_ADDR"), os.Getenv("KAFKA_TEST_BROKERS")
	if redisAddr == "" || brokers == "" {
		t.Logf("WORKERS_TEST_REDIS_ADDR or KAFKA_TEST_BROKERS isn't set: the workers' state for %v won't be removed", devices)
		return
	}
	cl, err := kgo.NewClient(append(kafkaauthtest.Tests(t, env), kgo.SeedBrokers(strings.Split(brokers, ",")...))...)
	if err != nil {
		t.Fatal(err)
	}
	adm := kadm.NewClient(cl)
	ctx, cancel := context.WithTimeout(context.Background(), stepTimeout)
	start, err := endOffsets(ctx, adm)
	cancel()
	if err != nil {
		cl.Close()
		t.Fatal(err)
	}
	group := setting("WORKERS_GROUP", "workers")
	password := setting("REDIS_PASSWORD", "")
	t.Cleanup(func() {
		defer cl.Close()
		ctx, cancel := context.WithTimeout(context.Background(), catchUpTimeout)
		defer cancel()
		if err := caughtUp(ctx, t, adm, group, start); err != nil {
			t.Errorf("the workers (group %s) didn't consume the test's frames: %v; device state for %v is left behind", group, err, devices)
			return
		}
		ctx, cancel = context.WithTimeout(context.Background(), stepTimeout)
		defer cancel()
		rdb, err := redisconntest.Dial(ctx, redisAddr, password)
		if err != nil {
			t.Errorf("forget devices %v: %v", devices, err)
			return
		}
		defer func() { _ = rdb.Close() }()
		pipe := rdb.Pipeline()
		for _, id := range devices {
			pipe.Del(ctx, deviceKey(id))
			pipe.ZRem(ctx, devicesKey, id)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			t.Errorf("forget devices %v: %v", devices, err)
		}
	})
}

// endOffsets returns the telemetry topic's end offset per partition.
func endOffsets(ctx context.Context, adm *kadm.Client) (map[int32]int64, error) {
	ends, err := adm.ListEndOffsets(ctx, telemetryTopic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return nil, fmt.Errorf("telemetry end offsets: %w", err)
	}
	out := map[int32]int64{}
	ends.Each(func(o kadm.ListedOffset) { out[o.Partition] = o.Offset })
	return out, nil
}

// caughtUp waits until group has committed every telemetry partition up to
// its end offset now, where frames were produced since start. It returns
// early, logging why, if no workers are running to record the frames: the
// group has no members on two looks in a row (one instance restarting has
// none for a moment, and would then redeliver what it hadn't committed), or
// doesn't exist.
func caughtUp(ctx context.Context, t testing.TB, adm *kadm.Client, group string, start map[int32]int64) error {
	ends, err := endOffsets(ctx, adm)
	if err != nil {
		return err
	}
	moved := produced(start, ends)
	if len(moved) == 0 {
		return nil
	}
	n, idle := len(moved), 0
	for {
		var err error
		if idle, err = idleLooks(ctx, adm, group, idle); err == nil && idle >= 2 {
			t.Logf("the workers' group %s has no members: not waiting for it to consume the test's frames", group)
			return nil
		}
		if err == nil && idle == 0 {
			var committed kadm.OffsetResponses
			if committed, err = adm.FetchOffsets(ctx, group); err == nil {
				err = committed.Error()
			}
			if err == nil {
				if n = behind(moved, committed); n == 0 {
					return nil
				}
			}
		}
		select {
		case <-ctx.Done():
			msg := fmt.Sprintf("%d of the %d partitions written to aren't committed up to their end", n, len(moved))
			if err != nil {
				return fmt.Errorf("%s (last error: %w): %w", msg, err, ctx.Err())
			}
			return fmt.Errorf("%s: %w", msg, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// idleLooks returns how many looks in a row, idle before this one, have
// found group with no members or not existing.
func idleLooks(ctx context.Context, adm *kadm.Client, group string, idle int) (int, error) {
	groups, err := adm.DescribeGroups(ctx, group)
	if err != nil {
		return 0, err
	}
	g, ok := groups[group]
	switch {
	case !ok, errors.Is(g.Err, kerr.GroupIDNotFound), g.Err == nil && (g.State == "Dead" || len(g.Members) == 0):
		return idle + 1, nil
	case g.Err != nil:
		return 0, g.Err
	}
	return 0, nil
}

// produced returns the end offsets of the partitions that grew from start
// to ends.
func produced(start, ends map[int32]int64) map[int32]int64 {
	out := map[int32]int64{}
	for p, end := range ends {
		if end > start[p] {
			out[p] = end
		}
	}
	return out
}

// behind is how many of the partitions in ends the group hasn't committed
// up to their end offset (a committed offset is the next one to read).
func behind(ends map[int32]int64, committed kadm.OffsetResponses) int {
	n := 0
	for p, end := range ends {
		if c, ok := committed.Lookup(telemetryTopic, p); !ok || c.At < end {
			n++
		}
	}
	return n
}
