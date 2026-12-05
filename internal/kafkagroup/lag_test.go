package kafkagroup

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
)

// lag returns a partition's lag as kadm reports it: from the commit, or from
// the log start if there's none.
func lag(p int32, start, commit, end int64) kadm.GroupMemberLag {
	l := kadm.GroupMemberLag{
		Topic: "alerts", Partition: p,
		Commit: kadm.Offset{At: commit},
		Start:  kadm.ListedOffset{Offset: start},
		End:    kadm.ListedOffset{Offset: end},
	}
	l.Lag = end - start
	if commit >= 0 {
		l.Lag = end - commit
	}
	return l
}

func groupLag(ls ...kadm.GroupMemberLag) kadm.GroupLag {
	g := kadm.GroupLag{}
	for _, l := range ls {
		if g[l.Topic] == nil {
			g[l.Topic] = map[int32]kadm.GroupMemberLag{}
		}
		g[l.Topic][l.Partition] = l
	}
	return g
}

// TestLagFromEnd checks a group that starts at the end doesn't count the
// records it skipped on a partition with no commit (#14), but does count
// those produced since.
func TestLagFromEnd(t *testing.T) {
	u := uncommittedEnds{}
	for _, step := range []struct {
		name string
		lag  kadm.GroupLag
		want int64
	}{
		// Partition 0 has 40 retained alerts and no commit; partition 1 is
		// committed 2 behind.
		{"first measured", groupLag(lag(0, 0, -1, 40), lag(1, 0, 8, 10)), 2},
		{"three alerts since, not yet committed", groupLag(lag(0, 0, -1, 43), lag(1, 0, 10, 10)), 3},
		{"committed", groupLag(lag(0, 0, 43, 43), lag(1, 0, 10, 10)), 0},
		// After a commit, the partition's lag is the commit's again.
		{"behind its commit", groupLag(lag(0, 0, 43, 45), lag(1, 0, 10, 10)), 2},
	} {
		if got := u.total(step.lag); got != step.want {
			t.Errorf("%s: lag = %d, want %d (kadm's total: %d)", step.name, got, step.want, step.lag.Total())
		}
	}

	// A partition that leaves the lag, moved or the group rebalancing (kadm
	// lists an uncommitted partition only while it's assigned in a stable
	// group), and comes back uncommitted starts over.
	u = uncommittedEnds{}
	u.total(groupLag(lag(0, 0, -1, 40)))
	u.total(groupLag(lag(1, 0, 5, 5)))
	if got := u.total(groupLag(lag(0, 0, -1, 50))); got != 0 {
		t.Errorf("partition measured again after leaving: lag = %d, want 0", got)
	}
}
