package kafkagroup

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestNewClientRebalancesQuickly checks the group settings behind the ≤ 3 s
// rebalance target (#14). NewClient doesn't connect, so no broker is needed.
func TestNewClientRebalancesQuickly(t *testing.T) {
	groupErrors := 0
	cl, err := NewClient([]string{"127.0.0.1:1"}, "group", "topic", kgo.NewOffset().AtEnd(), kgo.NewOffset().AtEnd(), func() { groupErrors++ })
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	if got := cl.OptValue(kgo.SessionTimeout); got != 2*time.Second {
		t.Errorf("session timeout = %v, want 2s", got)
	}
	hb, ok := cl.OptValue(kgo.HeartbeatInterval).(time.Duration)
	if !ok || hb > 2*time.Second/3 {
		t.Errorf("heartbeat interval = %v, want at most a third of the session timeout", cl.OptValue(kgo.HeartbeatInterval))
	}
	bs, _ := cl.OptValue(kgo.Balancers).([]kgo.GroupBalancer)
	if len(bs) != 1 || bs[0].ProtocolName() != "cooperative-sticky" {
		names := make([]string, len(bs))
		for i, b := range bs {
			names[i] = b.ProtocolName()
		}
		t.Errorf("balancers = %v, want only cooperative-sticky", names)
	}
	// A fetch already waiting holds up partitions taken over meanwhile.
	if got, ok := cl.OptValue(kgo.FetchMaxWait).(time.Duration); !ok || got > 250*time.Millisecond {
		t.Errorf("fetch max wait = %v, want at most 250ms", cl.OptValue(kgo.FetchMaxWait))
	}
	if got := cl.OptValue(kgo.DisableAutoCommit); got != true {
		t.Errorf("autocommit disabled = %v, want true: offsets are committed only after processing", got)
	}
	if got := cl.OptValue(kgo.BlockRebalanceOnPoll); got != true {
		t.Errorf("block rebalance on poll = %v, want true", got)
	}

	hooks, _ := cl.OptValue(kgo.WithHooks).([]kgo.Hook)
	for _, h := range hooks {
		if h, ok := h.(kgo.HookGroupManageError); ok {
			h.OnGroupManageError(kerr.UnknownMemberID)
		}
	}
	if groupErrors != 1 {
		t.Errorf("group errors counted = %d after one, want 1", groupErrors)
	}
}

// TestFatal checks a broker refusing the session timeout stops the service
// (#14), rather than leaving it retrying to join with nothing alerting.
func TestFatal(t *testing.T) {
	refused := &kgo.ErrGroupSession{Err: kerr.InvalidSessionTimeout}
	if err := Fatal(refused); err == nil || !errors.Is(err, kerr.InvalidSessionTimeout) {
		t.Errorf("Fatal(%v) = %v, want an error wrapping it", refused, err)
	}
	for _, err := range []error{
		&kgo.ErrGroupSession{Err: kerr.UnknownMemberID},
		&kgo.ErrGroupSession{Err: kerr.RebalanceInProgress},
		fmt.Errorf("fetch: %w", kerr.NotLeaderForPartition),
		errors.New("connection reset"),
	} {
		if got := Fatal(err); got != nil {
			t.Errorf("Fatal(%v) = %v, want nil: the client recovers from it", err, got)
		}
	}
}

func TestNewClientWithoutGroupErrorCounter(t *testing.T) {
	cl, err := NewClient([]string{"127.0.0.1:1"}, "group", "topic", kgo.NewOffset().AtEnd(), kgo.NewOffset().AtEnd(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	hooks, _ := cl.OptValue(kgo.WithHooks).([]kgo.Hook)
	for _, h := range hooks {
		if h, ok := h.(kgo.HookGroupManageError); ok {
			h.OnGroupManageError(kerr.UnknownMemberID) // mustn't panic
		}
	}
}
