package kafkagroup_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkaauth/kafkaauthtest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkagroup"
)

// The integration test checks, against the Kafka of the stack from `make up`,
// that a consumer's partitions are taken over within 3 s of it being killed
// (#14). Run it with `make test-integration`; it's skipped otherwise. It uses
// its own it-* topic and group, so it leaves the services' alone.

const (
	partitions = 6
	// takeOverWithin is #14's target.
	takeOverWithin = 3 * time.Second
	// childEnv names the topic and group a child process consumes in.
	childEnv = "KAFKAGROUP_TEST_CHILD"
)

func integrationEnv(t *testing.T) ([]string, map[string]string) {
	t.Helper()
	brokers, envFile := os.Getenv("KAFKA_TEST_BROKERS"), os.Getenv("INGEST_TEST_ENV_FILE")
	for name, v := range map[string]string{"KAFKA_TEST_BROKERS": brokers, "INGEST_TEST_ENV_FILE": envFile} {
		if v == "" {
			t.Skipf("%s isn't set: this test needs the stack from `make up`; run `make test-integration`", name)
		}
	}
	b, err := os.ReadFile(envFile) //nolint:gosec // path from the environment
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{}
	for line := range strings.Lines(string(b)) {
		line = strings.TrimSpace(line)
		if k, v, ok := strings.Cut(line, "="); ok && !strings.HasPrefix(line, "#") {
			env[k] = v
		}
	}
	return strings.Split(brokers, ","), env
}

// member is a consumer in the group, as the services run one: it commits
// after each poll and allows rebalancing between polls.
type member struct {
	cl *kgo.Client

	mu     sync.Mutex
	owned  map[int32]bool
	firsts map[int32]time.Time // when each partition's first record since reset arrived
}

func newMember(t testing.TB, brokers []string, env map[string]string, topic, group string) *member {
	t.Helper()
	m := &member{owned: map[int32]bool{}, firsts: map[int32]time.Time{}}
	opts := append(kafkaauthtest.Tests(t, env),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, ps map[string][]int32) { m.change(ps[topic], true) }),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, ps map[string][]int32) { m.change(ps[topic], false) }),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, ps map[string][]int32) { m.change(ps[topic], false) }),
	)
	cl, err := kafkagroup.NewClient(brokers, group, topic, kgo.NewOffset().AtStart(), kgo.NewOffset().AtStart(), func() {}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	m.cl = cl
	return m
}

func (m *member) change(ps []int32, owned bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, p := range ps {
		m.owned[p] = owned
	}
}

// run polls until ctx is cancelled, then leaves the group.
func (m *member) run(ctx context.Context) {
	defer m.cl.Close()
	for ctx.Err() == nil {
		fs := m.cl.PollFetches(ctx)
		now := time.Now()
		m.mu.Lock()
		fs.EachPartition(func(p kgo.FetchTopicPartition) {
			if _, ok := m.firsts[p.Partition]; !ok && len(p.Records) > 0 {
				m.firsts[p.Partition] = now
			}
		})
		m.mu.Unlock()
		if ctx.Err() == nil {
			_ = m.cl.CommitUncommittedOffsets(ctx)
		}
		m.cl.AllowRebalance()
	}
	m.cl.AllowRebalance()
}

func (m *member) ownedNow() []int32 {
	m.mu.Lock()
	defer m.mu.Unlock()
	var ps []int32
	for p, ok := range m.owned {
		if ok {
			ps = append(ps, p)
		}
	}
	slices.Sort(ps)
	return ps
}

// resetFirsts forgets which partitions have delivered records.
func (m *member) resetFirsts() {
	m.mu.Lock()
	defer m.mu.Unlock()
	clear(m.firsts)
}

func (m *member) firstsNow() map[int32]time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return maps.Clone(m.firsts)
}

// TestIntegrationKilledMemberTakenOverQuickly starts a second member of a
// group in a child process, kills it with SIGKILL, and checks the first
// member consumes its partitions again within 3 s (#14).
func TestIntegrationKilledMemberTakenOverQuickly(t *testing.T) {
	brokers, env := integrationEnv(t)
	tests := kafkaauthtest.Tests(t, env)
	admCl, err := kgo.NewClient(append(tests, kgo.SeedBrokers(brokers...))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admCl.Close) // after the deletes below, which run first
	adm := kadm.NewClient(admCl)
	suffix := fmt.Sprintf("%08x", rand.Uint32()) //nolint:gosec // a test topic name
	topic, group := "it-kafkagroup-"+suffix, "it-kafkagroup-"+suffix
	// -1: the brokers' default of 3 replicas, which their min.insync.replicas
	// of 2 needs for acks=all writes (#137).
	if _, err := adm.CreateTopic(t.Context(), partitions, -1, nil, topic); err != nil {
		t.Fatalf("create topic %s: %v", topic, err)
	}
	t.Cleanup(func() {
		_, _ = adm.DeleteGroups(context.Background(), group)
		_, _ = adm.DeleteTopics(context.Background(), topic)
	})

	// Every partition gets a record every 100 ms until the kill, and then
	// only the killed member's: the first member's go quiet, so a fetch it
	// has waiting on them must not hold up the takeover.
	var producing atomic.Pointer[[]int32]
	all := make([]int32, partitions)
	for p := range all {
		all[p] = int32(p) //nolint:gosec // a partition number
	}
	producing.Store(&all)
	prod, err := kgo.NewClient(append(tests, kgo.SeedBrokers(brokers...), kgo.DefaultProduceTopic(topic), kgo.RecordPartitioner(kgo.ManualPartitioner()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			for _, p := range *producing.Load() {
				prod.Produce(ctx, &kgo.Record{Partition: p, Value: []byte("x")}, nil)
			}
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()

	first := newMember(t, brokers, env, topic, group)
	done := make(chan struct{})
	go func() { defer close(done); first.run(ctx) }()
	defer func() { cancel(); <-done }()
	waitFor(t, 30*time.Second, "the first member to own every partition", func() bool { return len(first.ownedNow()) == partitions })

	// The second member, in a child process so it can be killed outright.
	// It stops by itself after 2 minutes, or once its stdin closes, so it
	// doesn't stay in the group if this process dies without killing it.
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestIntegrationKafkaGroupChild$", "-test.count=1", "-test.timeout=2m") //nolint:gosec // the test binary itself
	child.Env = append(os.Environ(), childEnv+"="+topic)
	out, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := child.StdinPipe(); err != nil {
		t.Fatal(err)
	}
	child.Stderr = os.Stderr
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = child.Process.Kill(); _ = child.Wait() }()
	// Its output other than the report goes to stderr, so its failures show.
	// The channel is closed if it exits without reporting.
	childOwns := make(chan []int32, 1)
	go func() {
		defer close(childOwns)
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			ps, ok := strings.CutPrefix(sc.Text(), "consuming ")
			if !ok {
				fmt.Fprintln(os.Stderr, "child:", sc.Text())
				continue
			}
			var owned []int32
			for f := range strings.FieldsSeq(ps) {
				p, _ := strconv.Atoi(f)
				owned = append(owned, int32(p)) //nolint:gosec // a partition number
			}
			childOwns <- owned
		}
	}()
	var taken []int32
	select {
	case owned, ok := <-childOwns:
		if !ok {
			t.Fatal("the child exited without consuming; its output is above")
		}
		taken = owned
	case <-time.After(30 * time.Second):
		t.Fatal("the child never consumed: did it join the group?")
	}
	waitFor(t, 10*time.Second, "the first member to give the child its partitions", func() bool {
		return len(first.ownedNow()) == partitions-len(taken)
	})

	producing.Store(&taken)
	time.Sleep(200 * time.Millisecond) // for records already sent to the others to be fetched
	first.resetFirsts()
	killedAt := time.Now()
	if err := child.Process.Kill(); err != nil { // SIGKILL: no LeaveGroup
		t.Fatal(err)
	}
	waitFor(t, 30*time.Second, "the first member to consume the child's partitions", func() bool {
		fs := first.firstsNow()
		for _, p := range taken {
			if _, ok := fs[p]; !ok {
				return false
			}
		}
		return true
	})
	fs := first.firstsNow()
	for _, p := range taken {
		took := fs[p].Sub(killedAt)
		t.Logf("partition %d consumed again %v after the kill", p, took.Round(time.Millisecond))
		if took > takeOverWithin {
			t.Errorf("partition %d consumed again %v after the kill, want within %v", p, took.Round(time.Millisecond), takeOverWithin)
		}
	}
}

// TestIntegrationKafkaGroupChild is the killed member: it runs only in the
// child process TestIntegrationKilledMemberTakenOverQuickly starts. It reports
// its partitions once it has consumed from all of them, then runs until killed.
func TestIntegrationKafkaGroupChild(t *testing.T) {
	topic := os.Getenv(childEnv)
	if topic == "" {
		t.Skip("run by TestIntegrationKilledMemberTakenOverQuickly")
	}
	brokers, env := integrationEnv(t)
	m := newMember(t, brokers, env, topic, topic)
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		os.Exit(1) // the parent is gone
	}()
	go func() {
		for {
			owned, fs := m.ownedNow(), m.firstsNow()
			if len(owned) > 0 && !slices.ContainsFunc(owned, func(p int32) bool { _, ok := fs[p]; return !ok }) {
				parts := make([]string, len(owned))
				for i, p := range owned {
					parts[i] = strconv.Itoa(int(p))
				}
				fmt.Println("consuming " + strings.Join(parts, " "))
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
	m.run(t.Context())
}

func waitFor(t *testing.T, d time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", d, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
