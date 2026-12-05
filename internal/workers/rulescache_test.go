package workers

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

// memoryRedis is the part of Redis rulesCache uses, in memory.
type memoryRedis struct {
	mu   sync.Mutex
	keys map[string]string
}

func (r *memoryRedis) Get(_ context.Context, key string) *redis.StringCmd {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.keys[key]
	if !ok {
		return redis.NewStringResult("", redis.Nil)
	}
	return redis.NewStringResult(v, nil)
}

func (r *memoryRedis) Set(_ context.Context, key string, value any, _ time.Duration) *redis.StatusCmd {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.keys == nil {
		r.keys = map[string]string{}
	}
	r.keys[key] = string(value.([]byte))
	return redis.NewStatusResult("OK", nil)
}

// cacheTestNow is an hour after cacheTestRows were loaded.
func cacheTestNow() time.Time { return time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC) }

func cacheTestRows() thresholdSnapshot {
	f := proto.Float64
	pat, ward := "pat-a", "icu"
	return thresholdSnapshot{
		LoadedAt: time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC),
		Rows: []thresholdRow{
			{Metric: "SPO2", Severity: "CRITICAL", Min: f(90)},
			{Metric: "HEART_RATE", Severity: "CRITICAL", Min: f(40), Max: f(150)},
			{Metric: "TEMPERATURE", Severity: "CRITICAL", Min: f(35), Max: f(39.5), WindowSeconds: 30},
			{Ward: &ward, Metric: "SPO2", Severity: "CRITICAL", Min: f(93)},
			{PatientID: &pat, Metric: "SPO2", Severity: "CRITICAL", Min: f(88)},
		},
		PatientWards: map[string]string{"pat-icu": ward},
	}
}

// TestWorkerStartsFromCachedThresholds checks a worker started while the
// database is down judges frames by the rules another worker cached (#84),
// and takes the database's once a reload succeeds.
func TestWorkerStartsFromCachedThresholds(t *testing.T) {
	rdb := &memoryRedis{}
	cache := rulesCache{rdb: rdb}
	log := slog.New(slog.DiscardHandler)

	// A worker with the database up loads the rules, and caches them.
	up := func(context.Context) (thresholdSnapshot, error) { return cacheTestRows(), nil }
	if _, err := newThresholds(t.Context(), loadRules(up, cache.save, time.Minute, log), cachedRules(cache.load, 24*time.Hour, cacheTestNow, time.Minute, log), newMetrics(), log); err != nil {
		t.Fatal(err)
	}

	// Another starts while it's down.
	dbErr := errors.New("connection refused")
	read := func(context.Context) (thresholdSnapshot, error) { return thresholdSnapshot{}, dbErr }
	m := newMetrics()
	th, err := newThresholds(t.Context(), loadRules(func(ctx context.Context) (thresholdSnapshot, error) { return read(ctx) }, cache.save, time.Minute, log),
		cachedRules(cache.load, 24*time.Hour, cacheTestNow, time.Minute, log), m, log)
	if err != nil {
		t.Fatalf("newThresholds() with the database down and rules cached: %v", err)
	}
	for patient, want := range map[string]float64{"pat-a": 88, "pat-icu": 93, "pat-other": 90} {
		if got := criticalRule(th.forPatient(patient), SpO2).Min; got == nil || *got != want {
			t.Errorf("%s: SpO2 critical min %v, want %v from the cached rules", patient, got, want)
		}
	}
	if got := criticalRule(th.forPatient("pat-other"), Temperature).Window; got != 30*time.Second {
		t.Errorf("temperature window %v, want 30s from the cached rules", got)
	}
	if v := testutil.ToFloat64(m.thresholdErrors); v != 1 {
		t.Errorf("threshold errors = %v, want 1 for the failed load", v)
	}

	// The database comes back with a change: the next reload replaces them.
	read = func(context.Context) (thresholdSnapshot, error) {
		s := cacheTestRows()
		s.Rows[0].Min = proto.Float64(91)
		return s, nil
	}
	if err := th.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := criticalRule(th.forPatient("pat-other"), SpO2).Min; got == nil || *got != 91 {
		t.Errorf("after a reload: SpO2 critical min %v, want 91 from the database", got)
	}
}

func TestNoUsableCachedThresholds(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	down := func(context.Context) (thresholdSnapshot, error) {
		return thresholdSnapshot{}, errors.New("connection refused")
	}
	noSave := func(context.Context, thresholdSnapshot) error { return nil }

	// Nothing cached.
	cache := rulesCache{rdb: &memoryRedis{}}
	if _, err := newThresholds(t.Context(), loadRules(down, noSave, time.Minute, log), cachedRules(cache.load, 24*time.Hour, cacheTestNow, time.Minute, log), newMetrics(), log); err == nil {
		t.Error("newThresholds() with the database down and nothing cached: error = nil, want error")
	}

	// A cached copy that no longer builds: the temperature default's window
	// is longer than this worker's, so no default CRITICAL rule is left.
	if err := cache.save(t.Context(), cacheTestRows()); err != nil {
		t.Fatal(err)
	}
	if _, err := newThresholds(t.Context(), loadRules(down, noSave, 10*time.Second, log), cachedRules(cache.load, 24*time.Hour, cacheTestNow, 10*time.Second, log), newMetrics(), log); err == nil {
		t.Error("newThresholds() with a cached copy that doesn't build: error = nil, want error")
	}

	// A copy older than the maximum age.
	if _, err := newThresholds(t.Context(), loadRules(down, noSave, time.Minute, log), cachedRules(cache.load, 59*time.Minute, cacheTestNow, time.Minute, log), newMetrics(), log); err == nil {
		t.Error("newThresholds() with a cached copy older than the maximum age: error = nil, want error")
	}

	// A copy dated more than a minute in the future never ages out. A
	// minute's clock difference between workers is allowed.
	future := cacheTestRows()
	future.LoadedAt = cacheTestNow().Add(2 * time.Minute)
	if err := cache.save(t.Context(), future); err != nil {
		t.Fatal(err)
	}
	if _, err := newThresholds(t.Context(), loadRules(down, noSave, time.Minute, log), cachedRules(cache.load, 24*time.Hour, cacheTestNow, time.Minute, log), newMetrics(), log); err == nil {
		t.Error("newThresholds() with a cached copy dated 2 minutes in the future: error = nil, want error")
	}
	future.LoadedAt = cacheTestNow().Add(30 * time.Second)
	if err := cache.save(t.Context(), future); err != nil {
		t.Fatal(err)
	}
	if _, err := newThresholds(t.Context(), loadRules(down, noSave, time.Minute, log), cachedRules(cache.load, 24*time.Hour, cacheTestNow, time.Minute, log), newMetrics(), log); err != nil {
		t.Errorf("newThresholds() with a cached copy dated 30s in the future: %v, want it used", err)
	}

	// A corrupt copy.
	cache.rdb.Set(t.Context(), rulesCacheKey, []byte("{"), 0)
	if _, err := newThresholds(t.Context(), loadRules(down, noSave, time.Minute, log), cachedRules(cache.load, 24*time.Hour, cacheTestNow, time.Minute, log), newMetrics(), log); err == nil {
		t.Error("newThresholds() with a corrupt cached copy: error = nil, want error")
	}
}

// TestThresholdsCachedOnlyWhenTheyBuild checks a broken table, which the
// running workers refuse, never replaces the cached copy.
func TestThresholdsCachedOnlyWhenTheyBuild(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	cache := rulesCache{rdb: &memoryRedis{}}
	good := cacheTestRows()
	if _, err := loadRules(func(context.Context) (thresholdSnapshot, error) { return good, nil }, cache.save, time.Minute, log)(t.Context()); err != nil {
		t.Fatal(err)
	}
	broken := thresholdSnapshot{LoadedAt: good.LoadedAt.Add(time.Hour)} // no default CRITICAL rules
	if _, err := loadRules(func(context.Context) (thresholdSnapshot, error) { return broken, nil }, cache.save, time.Minute, log)(t.Context()); err == nil {
		t.Fatal("loading an empty table: error = nil, want error")
	}
	got, err := cache.load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !got.LoadedAt.Equal(good.LoadedAt) || len(got.Rows) != len(good.Rows) {
		t.Errorf("cached copy loaded at %v with %d rows, want the good one", got.LoadedAt, len(got.Rows))
	}
}

func TestCachingFailureKeepsTheRules(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	failSave := func(context.Context, thresholdSnapshot) error { return errors.New("OOM command not allowed") }
	rs, err := loadRules(func(context.Context) (thresholdSnapshot, error) { return cacheTestRows(), nil }, failSave, time.Minute, log)(t.Context())
	if err != nil || rs == nil {
		t.Errorf("loadRules() with a failing cache = %v, %v; want the rules", rs, err)
	}
}

// criticalRule returns the CRITICAL rule for m, or the zero Rule.
func criticalRule(rules []Rule, m Metric) Rule {
	for _, r := range rules {
		if r.Metric == m && r.Severity == pulsesyncv1.Severity_SEVERITY_CRITICAL {
			return r
		}
	}
	return Rule{}
}

// TestBuildRulesSkipsRowsTheTableWouldRefuse checks a cached copy can't
// carry rules the thresholds table's constraints would refuse (#84): a
// default with such bounds is skipped, so without another the load fails.
func TestBuildRulesSkipsRowsTheTableWouldRefuse(t *testing.T) {
	f := proto.Float64
	log := slog.New(slog.DiscardHandler)
	pat, ward, emptyWard := "pat-a", "icu", ""
	longWard := strings.Repeat("é", 129) // 129 characters
	okWard := strings.Repeat("é", 128)   // 256 bytes, but 128 characters
	for name, row := range map[string]thresholdRow{
		"NaN min":           {Metric: "SPO2", Severity: "CRITICAL", Min: f(math.NaN())},
		"infinite max":      {Metric: "SPO2", Severity: "CRITICAL", Max: f(math.Inf(1))},
		"min not below max": {Metric: "SPO2", Severity: "CRITICAL", Min: f(95), Max: f(95)},
		"negative window":   {Metric: "SPO2", Severity: "CRITICAL", Min: f(90), WindowSeconds: -1},
	} {
		s := cacheTestRows()
		s.Rows[0] = row // replaces the SpO2 default
		if _, err := buildRules(s.Rows, s.PatientWards, time.Minute, log); err == nil {
			t.Errorf("%s: buildRules() error = nil, want the SpO2 default skipped and the load refused", name)
		}
	}
	for name, row := range map[string]thresholdRow{
		"patient and ward": {PatientID: &pat, Ward: &ward, Metric: "SPO2", Severity: "CRITICAL", Min: f(10)},
		"empty ward":       {Ward: &emptyWard, Metric: "SPO2", Severity: "CRITICAL", Min: f(10)},
		"ward too long":    {Ward: &longWard, Metric: "SPO2", Severity: "CRITICAL", Min: f(10)},
	} {
		s := cacheTestRows()
		s.Rows = append(s.Rows, row)
		s.PatientWards = map[string]string{"pat-b": "", "pat-c": longWard}
		rs, err := buildRules(s.Rows, s.PatientWards, time.Minute, log)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range []string{"pat-a", "pat-b", "pat-c"} {
			if got := criticalRule(rs.forPatient(p), SpO2).Min; got == nil || *got == 10 {
				t.Errorf("%s: %s has SpO2 critical min %v, want the row skipped", name, p, got)
			}
		}
	}
	if !tableAllows(thresholdRow{Ward: &okWard, Metric: "SPO2", Severity: "CRITICAL", Min: f(10)}) {
		t.Error("a ward of 128 multi-byte characters was refused; the table allows it")
	}
}

// TestInfiniteDefaultFailsTheLoad checks a default with a bound the API
// refuses but Postgres takes, written to the table directly, fails the load
// loudly rather than leaving the vital without a critical rule (#84).
func TestInfiniteDefaultFailsTheLoad(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	s := cacheTestRows()
	s.Rows[0].Min = proto.Float64(math.Inf(-1)) // the SpO2 default
	saved := false
	save := func(context.Context, thresholdSnapshot) error { saved = true; return nil }
	_, err := loadRules(func(context.Context) (thresholdSnapshot, error) { return s, nil }, save, time.Minute, log)(t.Context())
	if err == nil || !strings.Contains(err.Error(), "SPO2") {
		t.Errorf("loadRules() with an infinite SpO2 default: error = %v, want it naming SPO2", err)
	}
	if saved {
		t.Error("a table that doesn't build was cached")
	}
}
