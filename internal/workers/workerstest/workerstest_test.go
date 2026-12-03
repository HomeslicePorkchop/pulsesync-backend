package workerstest

import (
	"maps"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
)

func TestProduced(t *testing.T) {
	start := map[int32]int64{0: 0, 1: 5, 2: 7}
	ends := map[int32]int64{0: 0, 1: 9, 2: 7, 3: 2} // 3 is a partition added since
	if got, want := produced(start, ends), map[int32]int64{1: 9, 3: 2}; !maps.Equal(got, want) {
		t.Errorf("produced = %v, want %v", got, want)
	}
}

func TestBehind(t *testing.T) {
	committed := func(at map[int32]int64) kadm.OffsetResponses {
		ps := map[int32]kadm.OffsetResponse{}
		for p, o := range at {
			ps[p] = kadm.OffsetResponse{Offset: kadm.Offset{Topic: telemetryTopic, Partition: p, At: o}}
		}
		return kadm.OffsetResponses{telemetryTopic: ps}
	}
	ends := map[int32]int64{0: 10, 1: 4}
	for _, tt := range []struct {
		name      string
		committed kadm.OffsetResponses
		want      int
	}{
		{"caught up", committed(map[int32]int64{0: 10, 1: 4}), 0},
		{"past the end", committed(map[int32]int64{0: 12, 1: 4}), 0},
		{"one below its end", committed(map[int32]int64{0: 9, 1: 4}), 1},
		{"one never committed", committed(map[int32]int64{1: 4}), 1},
		{"no commits", nil, 2},
		{"another topic's", kadm.OffsetResponses{"alerts": {0: {Offset: kadm.Offset{At: 10}}, 1: {Offset: kadm.Offset{At: 4}}}}, 2},
	} {
		if got := behind(ends, tt.committed); got != tt.want {
			t.Errorf("%s: behind = %d, want %d", tt.name, got, tt.want)
		}
	}
}
