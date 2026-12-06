package failover

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

// adminScript lists, as admin, the partitions of every topic (the internal
// ones included, which the tests' user can't see) that have fewer in-sync
// replicas than replicas, or than min.insync.replicas. admin.properties reads
// admin's password as the nodes' healthcheck does.
const adminScript = `set -eu
if [ -n "${PULSESYNC_ADMIN_PASSWORD_FILE:-}" ]; then
	PULSESYNC_ADMIN_PASSWORD=$(cat "$PULSESYNC_ADMIN_PASSWORD_FILE")
	export PULSESYNC_ADMIN_PASSWORD
fi
for check in --under-replicated-partitions --under-min-isr-partitions; do
	/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9095,kafka-2:9095,kafka-3:9095 \
		--command-config /etc/kafka/pulsesync/admin.properties --describe "$check"
done
`

// waitFullyReplicated waits until no partition of any topic lacks an
// in-sync replica, asking through node's container, and fails the test if
// that doesn't happen within timeout.
func (s *stack) waitFullyReplicated(t *testing.T, node string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		cmd := exec.CommandContext(ctx, "docker", "compose", "-f", s.composeFile, //nolint:gosec // fixed command
			"exec", "-T", node, "sh", "-c", adminScript)
		// The tools list the partitions on stdout; warnings go to stderr,
		// which mustn't count as a partition.
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		cancel()
		if err == nil && strings.TrimSpace(string(out)) == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("partitions still lack in-sync replicas after %s (err %v):\n%s\nstderr:\n%s", timeout, err, out, &stderr)
		}
		time.Sleep(2 * time.Second)
	}
}

// waitLeaders waits until every partition of the services' topics has a
// leader other than node id, and fails the test if that doesn't happen
// within settleTimeout.
func (s *stack) waitLeaders(t *testing.T, id int32) {
	t.Helper()
	deadline := time.Now().Add(settleTimeout)
	for {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		md, err := s.adm.Metadata(ctx, topics...)
		cancel()
		last := ""
		if err != nil {
			last = err.Error()
		}
		for _, topic := range topics {
			if last != "" {
				break
			}
			td, found := md.Topics[topic]
			if !found || td.Err != nil || len(td.Partitions) == 0 {
				last = fmt.Sprintf("topic %s: %v", topic, td.Err)
				break
			}
			for _, p := range td.Partitions.Sorted() {
				if p.Err != nil || p.Leader < 0 || p.Leader == id {
					last = fmt.Sprintf("%s/%d: leader %d, ISR %v, err %v", topic, p.Partition, p.Leader, p.ISR, p.Err)
					break
				}
			}
		}
		if last == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("node %d's partitions didn't get other leaders within %s; last seen %s", id, settleTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// leads returns the telemetry partitions node id leads.
func (s *stack) leads(t *testing.T, id int32) []int32 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	md, err := s.adm.Metadata(ctx, telemetryTopic)
	if err != nil {
		t.Fatal(err)
	}
	var led []int32
	for _, p := range md.Topics[telemetryTopic].Partitions.Sorted() {
		if p.Leader == id {
			led = append(led, p.Partition)
		}
	}
	return led
}

// TestFailoverKafkaNodeStopped kills each Kafka node in turn, as a crash
// would, and checks that once its partitions have new leaders, ingest
// accepts a frame on every telemetry partition, the ones it led included,
// and a critical frame still raises an alert, which the alert service
// consumes; then restarts it and checks every partition of every topic gets
// back all its in-sync replicas with no other step (#137).
func TestFailoverKafkaNodeStopped(t *testing.T) {
	s := failoverStack(t, nodes)
	s.waitFullyReplicated(t, "kafka-1", rejoinTimeout)
	for i := range nodes {
		id := int32(i + 1)
		name := fmt.Sprintf("kafka-%d", id)
		if deadline, ok := t.Deadline(); ok && time.Until(deadline) < nodeBudget {
			t.Fatalf("%s left before the test's timeout, less than %s for %s: run with a longer -timeout", time.Until(deadline).Round(time.Second), nodeBudget, name)
		}
		// Another node to ask through while this one is down.
		other := fmt.Sprintf("kafka-%d", id%nodes+1)
		ok := t.Run(name, func(t *testing.T) {
			led := s.leads(t, id)
			if len(led) == 0 {
				t.Logf("%s leads none of %s's partitions; checking the others still take frames", name, telemetryTopic)
			}
			// Registered before the kill, which may fail after it took
			// effect, and run also if the test fails before restarting the
			// node, so the next node isn't stopped alongside it. Starting a
			// running node does nothing. t.Context() is done by then, so
			// this waits with its own.
			t.Cleanup(func() {
				s.compose(t, "start", name)
				s.waitFullyReplicated(t, other, rejoinTimeout)
			})
			s.compose(t, "kill", name)

			s.waitLeaders(t, id)
			alerts := s.alertsFromNow(t)
			// Each ingest copy's producer may still think the stopped node
			// leads a partition until a produce there fails (each copy has
			// its own, #138), so a frame may get 503 from a copy that hasn't
			// failed one yet; it learns the new leaders from that failure. So
			// a frame on each telemetry partition, the ones the stopped node
			// led included, must be accepted within probeTimeout, retrying a
			// refused one.
			probe := time.Now().Add(probeTimeout)
			for p, d := range s.spread {
				if code, reply := s.postUntilAccepted(t, func() *pulsesyncv1.TelemetryFrame { return frame(d) }, probe); code != http.StatusAccepted {
					t.Errorf("with %s stopped, POST a frame on %s/%d (led by it: %t): %d %q within %s, want 202",
						name, telemetryTopic, p, slices.Contains(led, int32(p)), code, reply, probeTimeout)
				}
			}
			critical := frame(s.critical[i])
			critical.Spo2Percent = proto.Float64(70)
			if code, reply := s.postUntilAccepted(t, func() *pulsesyncv1.TelemetryFrame { return critical }, time.Now().Add(probeTimeout)); code != http.StatusAccepted {
				t.Fatalf("with %s stopped, POST a critical frame: %d %q within %s, want 202", name, code, reply, probeTimeout)
			}
			s.waitConsumed(t, waitAlert(t, alerts, s.critical[i][1]))

			s.compose(t, "start", name)
			s.waitFullyReplicated(t, other, rejoinTimeout)
		})
		if !ok {
			// The next node's results would only repeat this failure.
			break
		}
	}
}

// postUntilAccepted posts next()'s frame until ingest accepts one or
// deadline passes, and returns the last status and reply. A frame sent again
// is stored once (storage deduplicates on device, seq and sent_at).
func (s *stack) postUntilAccepted(t *testing.T, next func() *pulsesyncv1.TelemetryFrame, deadline time.Time) (int, string) {
	t.Helper()
	for {
		code, reply := s.post(t, next())
		if code == http.StatusAccepted || time.Now().After(deadline) {
			return code, reply
		}
		time.Sleep(500 * time.Millisecond)
	}
}
