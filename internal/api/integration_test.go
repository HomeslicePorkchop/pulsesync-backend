package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/alertsig"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkaauth/kafkaauthtest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/workers/workerstest"
)

// The integration tests run the API's handlers in-process against the stack
// from `make up` (real TimescaleDB and Kafka), with tokens signed by a test
// key, and check the api container answers. Run them with
// `make test-integration`; they're skipped otherwise.
type stack struct {
	db      *pgxpool.Pool
	dsn     string
	brokers []string
	// auth connects to Kafka as the integration tests' user, apiAuth as the API.
	auth, apiAuth []kgo.Opt
	kafka         *kgo.Client
	// apiURL is the api container through Kong (#25).
	apiURL   string
	fleetKey string
	// dashboardOrigins and liveOrigins are Kong's CORS origins and the API's
	// live feed origins, as configured for the stack.
	dashboardOrigins []string
	liveOrigins      []string
	// redisAddr and redisPassword reach the workers' Redis; an empty address
	// skips the tests that need it.
	redisAddr, redisPassword string
	// env is infra/.env.
	env map[string]string
}

// alertKey is the workers' alert signing key, from infra/.env's LOG_HASH_KEY
// as the stack's services have it.
func (s stack) alertKey() alertsig.Key {
	return alertsig.NewKey(config.Secret(s.env["LOG_HASH_KEY"]))
}

func integrationStack(t *testing.T) stack {
	t.Helper()
	brokers, envFile := os.Getenv("KAFKA_TEST_BROKERS"), os.Getenv("INGEST_TEST_ENV_FILE")
	for name, v := range map[string]string{"KAFKA_TEST_BROKERS": brokers, "INGEST_TEST_ENV_FILE": envFile} {
		if v == "" {
			t.Skipf("%s isn't set: these tests need the stack from `make up`; run `make test-integration`", name)
		}
	}
	env := readEnvFile(t, envFile)
	setting := func(k, def string) string {
		if v := os.Getenv(k); v != "" {
			return v
		}
		if v := env[k]; v != "" {
			return v
		}
		return def
	}
	// Built from the settings, never printed: it carries the password.
	dsn := (&url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(setting("POSTGRES_USER", ""), setting("POSTGRES_PASSWORD", "")),
		Host:     "127.0.0.1:" + setting("POSTGRES_HOST_PORT", "5432"),
		Path:     setting("POSTGRES_DB", ""),
		RawQuery: "sslmode=disable",
	}).String()
	db, err := pgxpool.New(t.Context(), dsn)
	if err != nil {
		t.Fatal("connect to TimescaleDB failed")
	}
	t.Cleanup(db.Close)
	auth := kafkaauthtest.Tests(t, env)
	kafka, err := kgo.NewClient(append(auth, kgo.SeedBrokers(strings.Split(brokers, ",")...))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(kafka.Close)
	return stack{db: db, dsn: dsn, brokers: strings.Split(brokers, ","), auth: auth, apiAuth: kafkaauthtest.Opts(t, env, "api", "KAFKA_API_PASSWORD"), kafka: kafka, apiURL: os.Getenv("API_TEST_URL"), fleetKey: env["SIM_FLEET_API_KEY"],
		dashboardOrigins: strings.Split(setting("DASHBOARD_ORIGINS", "http://localhost:5173,http://127.0.0.1:5173"), ","),
		liveOrigins:      strings.Split(setting("API_LIVE_ORIGINS", "localhost:5173,127.0.0.1:5173"), ","),
		redisAddr:        os.Getenv("WORKERS_TEST_REDIS_ADDR"), redisPassword: setting("REDIS_PASSWORD", ""),
		env: env,
	}
}

// readEnvFile parses KEY=value lines, ignoring comments and blank lines.
func readEnvFile(t *testing.T, path string) map[string]string {
	t.Helper()
	b, err := os.ReadFile(path) //nolint:gosec // path from the environment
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
	return env
}

// testPatient adds a patient no other test or simulator uses, in a ward of its
// own, with one device, and deletes them and their telemetry afterwards.
func (s stack) testPatient(t *testing.T) (patient, ward, device string) {
	t.Helper()
	n := rand.Uint32() //nolint:gosec // not security-sensitive
	patient, ward, device = fmt.Sprintf("it-api-pat-%08x", n), fmt.Sprintf("it-api-ward-%08x", n), fmt.Sprintf("it-api-dev-%08x", n)
	if _, err := s.db.Exec(t.Context(), `INSERT INTO patients (id, display_name, ward) VALUES ($1, 'Integration test', $2)`, patient, ward); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(t.Context(), `INSERT INTO devices (id, patient_id) VALUES ($1, $2)`, device, patient); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = s.db.Exec(ctx, `DELETE FROM telemetry WHERE patient_id = $1`, patient)
		_, _ = s.db.Exec(ctx, `DELETE FROM devices WHERE id = $1`, device)
		_, _ = s.db.Exec(ctx, `DELETE FROM patients WHERE id = $1`, patient)
	})
	return patient, ward, device
}

// testLookback is the compose stack's OpenAlertsLookback: the workers'
// default renotify and clear times, plus a minute.
const testLookback = 7 * time.Minute

// apiServer serves the API's handlers in-process. uid-c is a clinician and
// uid-v a viewer; the feed consumes the real topics as Run does.
func (s stack) apiServer(t *testing.T) *httptest.Server {
	t.Helper()
	return s.apiServerFor(t, fixedStaff{"uid-c": clinician, "uid-v": viewer})
}

// apiServerFor is apiServer with staff as the staff list.
func (s stack) apiServerFor(t *testing.T, staff fixedStaff) *httptest.Server {
	t.Helper()
	m := newMetrics()
	log := slog.New(slog.DiscardHandler)
	st := newStore(s.db)
	h := newHub(m, testLookback)
	if err := h.refreshDirectory(t.Context(), st); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	closeFeed, err := startFeed(ctx, s.brokers, s.apiAuth, h, testLookback, 5*time.Minute, s.alertKey(), m, log)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); closeFeed() })
	auth := testAuth(staff)
	handler, _ := routes(&handlers{store: st, now: time.Now, maxSkew: 5 * time.Minute, m: m, log: log}, auth,
		&live{hub: h, auth: auth, authTimeout: liveAuthTimeout, done: ctx.Done(), m: m, log: log}, m)
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

func token(t *testing.T, uid string) string {
	t.Helper()
	return mint(t, time.Now(), func(c jwt.MapClaims, _ *jwt.Token) { c["sub"] = uid })
}

// call sends a request with uid's token (none if uid is empty) and decodes
// the JSON reply into out, if given. It returns the status code.
func call(t *testing.T, srv *httptest.Server, uid, method, path, body string, out any) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, srv.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if uid != "" {
		req.Header.Set("Authorization", "Bearer "+token(t, uid))
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	if out != nil && resp.StatusCode < 300 {
		if err := json.Unmarshal(b, out); err != nil {
			t.Fatalf("%s %s: %v in %s", method, path, err, b)
		}
	}
	return resp.StatusCode
}

func TestIntegrationREST(t *testing.T) {
	s := integrationStack(t)
	patient, ward, device := s.testPatient(t)
	srv := s.apiServer(t)

	var patients struct{ Patients []Patient }
	if code := call(t, srv, "uid-v", "GET", "/v1/patients?ward="+url.QueryEscape(ward), "", &patients); code != 200 ||
		len(patients.Patients) != 1 || patients.Patients[0].ID != patient || len(patients.Patients[0].DeviceIDs) != 1 || patients.Patients[0].DeviceIDs[0] != device {
		t.Fatalf("GET /v1/patients?ward= = %d %+v, want the test patient with its device", code, patients)
	}
	var wards struct{ Wards []Ward }
	call(t, srv, "uid-v", "GET", "/v1/wards", "", &wards)
	found := false
	for _, w := range wards.Wards {
		found = found || (w.Name == ward && w.Patients == 1)
	}
	if !found {
		t.Errorf("GET /v1/wards doesn't list %s with 1 patient", ward)
	}
	assertPatientFilters(t, s, srv, patient, ward)
	var devices struct{ Devices []Device }
	if call(t, srv, "uid-v", "GET", "/v1/devices?patient="+patient, "", &devices); len(devices.Devices) != 1 || devices.Devices[0].ID != device {
		t.Errorf("GET /v1/devices?patient= = %+v", devices)
	}
	for path, want := range map[string]int{
		"/v1/patients/no-such-patient":            404,
		"/v1/patients/no-such-patient/thresholds": 404,
		"/v1/patients/no-such-patient/telemetry":  404,
		"/v1/patients/" + patient:                 200,
	} {
		if code := call(t, srv, "uid-v", "GET", path, "", nil); code != want {
			t.Errorf("GET %s = %d, want %d", path, code, want)
		}
	}
	if code := call(t, srv, "", "GET", "/v1/patients", "", nil); code != 401 {
		t.Errorf("GET /v1/patients without a token = %d, want 401", code)
	}
	if code := call(t, srv, "uid-nobody", "GET", "/v1/patients", "", nil); code != 403 {
		t.Errorf("GET /v1/patients as a non-staff user = %d, want 403", code)
	}
}

// assertPatientFilters checks GET /v1/patients lists everyone by default,
// only the ward's patients with ward, and only those in no ward with
// unassigned=true, which GET /v1/wards counts (#61).
func assertPatientFilters(t *testing.T, s stack, srv *httptest.Server, patient, ward string) {
	t.Helper()
	n := rand.Uint32() //nolint:gosec // not security-sensitive
	noWard := fmt.Sprintf("it-api-pat-%08x", n)
	if _, err := s.db.Exec(t.Context(), `INSERT INTO patients (id, display_name, ward) VALUES ($1, 'Integration test', NULL)`, noWard); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = s.db.Exec(context.Background(), `DELETE FROM patients WHERE id = $1`, noWard) })

	list := func(path string) []Patient {
		t.Helper()
		return listPatients(t, srv, path)
	}
	ids := func(path string) []string {
		t.Helper()
		var ids []string
		for _, p := range list(path) {
			ids = append(ids, p.ID)
		}
		return ids
	}
	unassignedCount := func() int {
		t.Helper()
		var wards struct{ Unassigned *int }
		if code := call(t, srv, "uid-v", "GET", "/v1/wards", "", &wards); code != 200 || wards.Unassigned == nil {
			t.Fatalf("GET /v1/wards = %d with unassigned %v", code, wards.Unassigned)
		}
		return *wards.Unassigned
	}
	setWard := func(ward *string) {
		t.Helper()
		if _, err := s.db.Exec(t.Context(), `UPDATE patients SET ward = $2 WHERE id = $1`, noWard, ward); err != nil {
			t.Fatal(err)
		}
	}

	// Other packages' integration tests add and remove patients meanwhile,
	// so these check only this test's patients, not whole lists or counts.
	for _, path := range []string{"/v1/patients", "/v1/patients?ward=", "/v1/patients?unassigned=false"} {
		got := ids(path)
		if !slices.Contains(got, patient) || !slices.Contains(got, noWard) {
			t.Errorf("GET %s doesn't list both %s and %s", path, patient, noWard)
		}
	}
	if got := ids("/v1/patients?ward=" + url.QueryEscape(ward)); !slices.Equal(got, []string{patient}) {
		t.Errorf("GET /v1/patients?ward= = %v, want only %s", got, patient)
	}
	unassigned := list("/v1/patients?unassigned=true")
	if !slices.ContainsFunc(unassigned, func(p Patient) bool { return p.ID == noWard }) ||
		slices.ContainsFunc(unassigned, func(p Patient) bool { return p.ID == patient }) {
		t.Errorf("GET /v1/patients?unassigned=true doesn't list %s, or lists %s", noWard, patient)
	}
	for _, p := range unassigned {
		if p.Ward != nil {
			t.Errorf("GET /v1/patients?unassigned=true lists %s, in ward %s", p.ID, *p.Ward)
		}
	}
	// Giving the patient a ward counts one fewer, unless another test adds
	// or removes a wardless patient in between, so it tries a few times.
	counted := false
	for range 5 {
		before := unassignedCount()
		setWard(&ward)
		after := unassignedCount()
		if counted = before-after == 1; counted {
			break
		}
		setWard(nil)
	}
	if !counted {
		t.Errorf("GET /v1/wards didn't count one fewer unassigned patient when one got a ward")
	} else if got := ids("/v1/patients?unassigned=true"); slices.Contains(got, noWard) {
		t.Errorf("GET /v1/patients?unassigned=true lists %s after it got a ward", noWard)
	}

	for _, path := range []string{
		"/v1/patients?unassigned=true&ward=" + url.QueryEscape(ward),
		"/v1/patients?unassigned=true&ward=",
		"/v1/patients?unassigned=yes",
	} {
		if code := call(t, srv, "uid-v", "GET", path, "", nil); code != 400 {
			t.Errorf("GET %s = %d, want 400", path, code)
		}
	}
}

// patientsPage is a GET /v1/patients reply.
type patientsPage struct {
	Patients []Patient
	Next     *string
}

// listPatients returns every patient GET path lists, following next.
func listPatients(t *testing.T, srv *httptest.Server, path string) []Patient {
	t.Helper()
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	var all []Patient
	after := ""
	for pages := 0; ; pages++ {
		p := path
		if after != "" {
			p += sep + "after=" + url.QueryEscape(after)
		}
		if pages > 1000 {
			t.Fatalf("GET %s: more than 1000 pages", path)
		}
		var page patientsPage
		if code := call(t, srv, "uid-v", "GET", p, "", &page); code != 200 {
			t.Fatalf("GET %s = %d (page %d)", p, code, pages)
		}
		all = append(all, page.Patients...)
		if page.Next == nil {
			return all
		}
		after = *page.Next
	}
}

// TestIntegrationPatientsPaging checks GET /v1/patients pages through a ward
// and through the patients in no ward in ID order, each patient once, and
// returns at most 1000 by default (#64).
func TestIntegrationPatientsPaging(t *testing.T) {
	s := integrationStack(t)
	srv := s.apiServer(t)
	n := rand.Uint32() //nolint:gosec // not security-sensitive
	ward := fmt.Sprintf("it-page-ward-%08x", n)
	prefix := fmt.Sprintf("it-page-pat-%08x-", n)
	t.Cleanup(func() { _, _ = s.db.Exec(context.Background(), `DELETE FROM patients WHERE id LIKE $1`, prefix+"%") })
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := s.db.Exec(t.Context(), sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	// Five in the ward, three in none.
	exec(`INSERT INTO patients (id, display_name, ward)
		SELECT $1 || 'w' || i, 'Integration test', $2 FROM generate_series(1, 5) i`, prefix, ward)
	exec(`INSERT INTO patients (id, display_name) SELECT $1 || 'u' || i, 'Integration test' FROM generate_series(1, 3) i`, prefix)

	// Two at a time, with a patient added to the ward between pages, before
	// the cursor: every patient once, in order, and the new one in none.
	var got []string
	after := ""
	for pages := 0; ; pages++ {
		p := "/v1/patients?limit=2&ward=" + url.QueryEscape(ward)
		if after != "" {
			p += "&after=" + url.QueryEscape(after)
		}
		var page patientsPage
		if code := call(t, srv, "uid-v", "GET", p, "", &page); code != 200 || len(page.Patients) > 2 || pages > 3 {
			t.Fatalf("page %d = %d with %d patients", pages, code, len(page.Patients))
		}
		for _, pt := range page.Patients {
			got = append(got, pt.ID)
		}
		if pages == 0 {
			exec(`INSERT INTO patients (id, display_name, ward) VALUES ($1, 'Integration test', $2)`, prefix+"w0", ward)
		}
		if page.Next == nil {
			break
		}
		after = *page.Next
	}
	if want := []string{prefix + "w1", prefix + "w2", prefix + "w3", prefix + "w4", prefix + "w5"}; !slices.Equal(got, want) {
		t.Errorf("paged through %v, want %v", got, want)
	}

	// The patients in no ward, a few at a time among other tests'.
	var unassigned []string
	for _, pt := range listPatients(t, srv, "/v1/patients?unassigned=true&limit=2") {
		if strings.HasPrefix(pt.ID, prefix) {
			unassigned = append(unassigned, pt.ID)
		}
	}
	if want := []string{prefix + "u1", prefix + "u2", prefix + "u3"}; !slices.Equal(unassigned, want) {
		t.Errorf("paged through %v in no ward, want %v", unassigned, want)
	}

	// Without a limit, 1000 and a next, then the rest.
	big := fmt.Sprintf("it-page-big-%08x", n)
	exec(`INSERT INTO patients (id, display_name, ward)
		SELECT $1 || 'b' || lpad(i::text, 4, '0'), 'Integration test', $2 FROM generate_series(1, 1001) i`, prefix, big)
	var first patientsPage
	if code := call(t, srv, "uid-v", "GET", "/v1/patients?ward="+url.QueryEscape(big), "", &first); code != 200 ||
		len(first.Patients) != 1000 || first.Next == nil {
		t.Fatalf("GET a ward of 1001 = %d with %d patients and next %v, want 1000 and a next", code, len(first.Patients), first.Next)
	}
	var rest patientsPage
	if code := call(t, srv, "uid-v", "GET", "/v1/patients?ward="+url.QueryEscape(big)+"&after="+url.QueryEscape(*first.Next), "", &rest); code != 200 ||
		len(rest.Patients) != 1 || rest.Patients[0].ID != prefix+"b1001" || rest.Next != nil {
		t.Errorf("its second page = %d with %v and next %v, want only %sb1001", code, rest.Patients, rest.Next, prefix)
	}

	// Text Postgres can't hold is refused before it reaches the database,
	// rather than failing there (500).
	for p, want := range map[string]int{
		"/v1/patients?limit=0":    400,
		"/v1/patients?limit=1001": 400,
		"/v1/patients?after=%21":  400,
		"/v1/patients?after=AA":   400,
		"/v1/patients?after=" + url.QueryEscape(patientCursor("pat\x00")): 400,
		"/v1/patients?limit=1000":        200,
		"/v1/patients?ward=%FF":          400,
		"/v1/patients?ward=%00":          400,
		"/v1/devices?patient=%FF":        400,
		"/v1/patients/%FF":               404,
		"/v1/patients/pat%00/thresholds": 404,
		"/v1/patients/%C3/alerts":        404,
	} {
		if code := call(t, srv, "uid-v", "GET", p, "", nil); code != want {
			t.Errorf("GET %s = %d, want %d", p, code, want)
		}
	}
}

// TestIntegrationPatientWardsAreNamed checks a patient's ward is a name of 1
// to 128 bytes or NULL, as the API takes ward names, and that migration
// 000010 moves empty wards to none (#64).
func TestIntegrationPatientWardsAreNamed(t *testing.T) {
	s := integrationStack(t)
	id := fmt.Sprintf("it-ward-pat-%08x", rand.Uint32()) //nolint:gosec // not security-sensitive
	t.Cleanup(func() { _, _ = s.db.Exec(context.Background(), `DELETE FROM patients WHERE id = $1`, id) })
	for _, ward := range []string{"", strings.Repeat("w", 129), strings.Repeat("ä", 65)} {
		_, err := s.db.Exec(t.Context(), `INSERT INTO patients (id, display_name, ward) VALUES ($1, 'Integration test', $2)`, id, ward)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.ConstraintName != "patients_ward_length" {
			t.Errorf("inserting a patient in ward %q: %v, want patients_ward_length violated", ward, err)
		}
	}
	if _, err := s.db.Exec(t.Context(), `INSERT INTO patients (id, display_name, ward) VALUES ($1, 'Integration test', $2)`, id, strings.Repeat("ä", 64)); err != nil {
		t.Errorf("inserting a patient in a ward of 128 bytes: %v", err)
	}
	if _, err := s.db.Exec(t.Context(), `DELETE FROM patients WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}

	// The down and up migrations, in a transaction that's rolled back.
	migration := func(name string) string {
		t.Helper()
		b, err := os.ReadFile("../../migrations/000010_patients_ward_check." + name + ".sql") //nolint:gosec // a migration in this repo
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	tx, err := s.db.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	for _, sql := range []string{
		migration("down"),
		`INSERT INTO patients (id, display_name, ward) VALUES ('` + id + `', 'Integration test', '')`,
		migration("up"),
	} {
		if _, err := tx.Exec(t.Context(), sql); err != nil {
			t.Fatal(err)
		}
	}
	var ward *string
	if err := tx.QueryRow(t.Context(), `SELECT ward FROM patients WHERE id = $1`, id).Scan(&ward); err != nil || ward != nil {
		t.Errorf("after migrating, a '' ward = %v (%v), want NULL", ward, err)
	}
}

// TestIntegrationSimulatorWards checks `make seed-sim` (run by `make up`)
// placed the default simulated patients in wards round-robin, so the ward
// overview has something to show (#26). It assumes, as in CI, that the
// volume was first seeded with the default SIM_WARDS and nobody has moved
// sim-pat-00001, -00004 or -00005 since.
func TestIntegrationSimulatorWards(t *testing.T) {
	s := integrationStack(t)
	srv := s.apiServer(t)
	var wards struct{ Wards []Ward }
	if code := call(t, srv, "uid-v", "GET", "/v1/wards", "", &wards); code != 200 {
		t.Fatalf("GET /v1/wards = %d", code)
	}
	sizes := map[string]int{}
	for _, w := range wards.Wards {
		sizes[w.Name] = w.Patients
	}
	for _, w := range []string{"sim-ward-01", "sim-ward-02", "sim-ward-03", "sim-ward-04"} {
		if sizes[w] < 25 { // more if seed-sim ran with more devices
			t.Errorf("ward %s has %d patients, want at least 25 of the 100 simulated ones", w, sizes[w])
		}
	}
	for patient, want := range map[string]string{"sim-pat-00001": "sim-ward-01", "sim-pat-00004": "sim-ward-04", "sim-pat-00005": "sim-ward-01"} {
		var p Patient
		if code := call(t, srv, "uid-v", "GET", "/v1/patients/"+patient, "", &p); code != 200 || p.Ward == nil || *p.Ward != want {
			t.Errorf("GET /v1/patients/%s = %d, ward %v; want %s", patient, code, p.Ward, want)
		}
	}
}

func TestIntegrationThresholdEdits(t *testing.T) {
	s := integrationStack(t)
	patient, _, _ := s.testPatient(t)
	srv := s.apiServer(t)
	listener, err := pgx.Connect(t.Context(), s.dsn)
	if err != nil {
		t.Fatal("connect to TimescaleDB failed")
	}
	t.Cleanup(func() { _ = listener.Close(context.Background()) })
	if _, err := listener.Exec(t.Context(), "LISTEN "+thresholdsChannel); err != nil {
		t.Fatal(err)
	}
	notified := func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		_, err := listener.WaitForNotification(ctx)
		return err == nil
	}
	effective := func() map[string]Threshold {
		var out struct{ Thresholds []Threshold }
		if code := call(t, srv, "uid-v", "GET", "/v1/patients/"+patient+"/thresholds", "", &out); code != 200 {
			t.Fatalf("GET thresholds = %d", code)
		}
		m := map[string]Threshold{}
		for _, th := range out.Thresholds {
			m[th.Metric+"/"+th.Severity] = th
		}
		return m
	}
	before := effective()
	if len(before) != 6 || before["spo2/critical"].Source != "default" || *before["spo2/critical"].MinValue != 90 {
		t.Fatalf("effective rules before any edit = %+v, want the six defaults", before)
	}

	path := "/v1/patients/" + patient + "/thresholds/spo2/critical"
	if code := call(t, srv, "uid-v", "PUT", path, `{"min_value": 92, "max_value": null}`, nil); code != 403 {
		t.Errorf("a viewer's PUT = %d, want 403", code)
	}
	if code := call(t, srv, "uid-c", "PUT", path, `{"min_value": 92}`, nil); code != 400 {
		t.Errorf("a PUT without max_value = %d, want 400", code)
	}
	if code := call(t, srv, "uid-c", "PUT", "/v1/patients/"+patient+"/thresholds/glucose/critical", `{"min_value": 1, "max_value": null}`, nil); code != 404 {
		t.Errorf("a PUT for an unknown metric = %d, want 404", code)
	}
	var set Threshold
	if code := call(t, srv, "uid-c", "PUT", path, `{"min_value": 92, "max_value": null, "expected_min": 90, "expected_max": null}`, &set); code != 200 ||
		set.Source != "override" || *set.MinValue != 92 || set.MaxValue != nil || set.WindowSeconds != 0 {
		t.Fatalf("PUT = %d %+v, want the override in force", code, set)
	}
	if !notified() {
		t.Error("no thresholds_changed notification after the PUT")
	}
	after := effective()
	if after["spo2/critical"].Source != "override" || *after["spo2/critical"].MinValue != 92 || after["spo2/warning"].Source != "default" {
		t.Errorf("effective rules after the PUT = %+v", after)
	}

	var reset Threshold
	if code := call(t, srv, "uid-c", "DELETE", path+"?expected_min=92&expected_max=null", "", &reset); code != 200 || reset.Source != "default" || *reset.MinValue != 90 {
		t.Errorf("DELETE = %d %+v, want the default back", code, reset)
	}
	if !notified() {
		t.Error("no thresholds_changed notification after the DELETE")
	}
	if code := call(t, srv, "uid-c", "DELETE", path+"?expected_min=90&expected_max=null", "", nil); code != 404 {
		t.Errorf("a second DELETE = %d, want 404", code)
	}
	var changes struct{ Changes []ThresholdChange }
	call(t, srv, "uid-v", "GET", "/v1/patients/"+patient+"/thresholds/changes", "", &changes)
	if c := changes.Changes; len(c) != 2 || c[0].Action != "reset" || c[1].Action != "set" ||
		*c[1].OldMin != 90 || *c[1].NewMin != 92 || *c[0].OldMin != 92 || *c[0].NewMin != 90 || c[1].ChangedBy != "uid-c" {
		t.Errorf("changes = %+v, want the set (90 → 92) then the reset (92 → 90) by uid-c, newest first", c)
	}
}

// TestIntegrationWorkersApplyEditsAtOnce checks that the workers container
// applies an edit when it's announced, not at its next 30 s reload: a frame
// that breaches only the edited bound raises an alert within seconds, and the
// workers count the notification (so an interval reload landing in the window
// can't make the test pass on its own).
func TestIntegrationWorkersApplyEditsAtOnce(t *testing.T) {
	s := integrationStack(t)
	promURL := os.Getenv("WORKERS_TEST_PROMETHEUS_URL")
	if promURL == "" {
		t.Skip("WORKERS_TEST_PROMETHEUS_URL isn't set; can't check the workers were notified")
	}
	// A scrape taken after now includes every notification so far.
	notifiedBefore := notifiedTotal(t, promURL, time.Now())
	patient, _, device := s.testPatient(t)
	// The running workers get the frames too (#106).
	workerstest.ForgetDevices(t, s.env, device)
	srv := s.apiServer(t)
	ends, err := kadm.NewClient(s.kafka).ListEndOffsets(t.Context(), alertsTopic)
	if err != nil {
		t.Fatal(err)
	}
	from := map[string]map[int32]kgo.Offset{alertsTopic: {}}
	ends.Each(func(o kadm.ListedOffset) { from[alertsTopic][o.Partition] = kgo.NewOffset().At(o.Offset) })
	alerts, err := kgo.NewClient(append(slices.Clip(s.auth), kgo.SeedBrokers(s.brokers...), kgo.ConsumePartitions(from))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(alerts.Close)

	path := "/v1/patients/" + patient + "/thresholds/spo2/critical"
	if code := call(t, srv, "uid-c", "PUT", path, `{"min_value": 95, "max_value": null, "expected_min": 90, "expected_max": null}`, nil); code != 200 {
		t.Fatalf("PUT = %d", code)
	}
	edited := time.Now()
	// Give the workers a moment to reload, well inside their 30 s interval.
	time.Sleep(time.Second)
	f := liveFrame(patient, 1)
	f.DeviceId, f.Spo2Percent = device, proto.Float64(92) // above the default 90, below 95
	b, err := proto.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.kafka.ProduceSync(t.Context(), &kgo.Record{Topic: telemetryTopic, Key: []byte(patient), Value: b}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithDeadline(t.Context(), deadline)
		fetches := alerts.PollFetches(ctx)
		cancel()
		var got *pulsesyncv1.Alert
		fetches.EachRecord(func(r *kgo.Record) {
			var a pulsesyncv1.Alert
			if proto.Unmarshal(r.Value, &a) == nil && a.GetPatientId() == patient && a.GetSeverity() == pulsesyncv1.Severity_SEVERITY_CRITICAL {
				got = &a
			}
		})
		if got != nil {
			if got.GetMetric() != pulsesyncv1.Metric_METRIC_SPO2 || got.GetThreshold() != 95 {
				t.Errorf("alert = %v, want SpO2 92 below the edited 95", got)
			}
			t.Logf("alert %s after the edit", time.Since(edited).Round(time.Millisecond))
			if n := notifiedTotal(t, promURL, time.Now()); n <= notifiedBefore {
				t.Errorf("workers_thresholds_notified_total = %v, was %v before the edit: the alert came from an interval reload, not the notification", n, notifiedBefore)
			}
			return
		}
	}
	t.Fatal("no critical alert under the edited bound within 9 s of the edit: the workers didn't reload on the notification")
}

// notifiedTotal waits for Prometheus to scrape the workers after since (it
// scrapes every 5 s) and returns their workers_thresholds_notified_total.
func notifiedTotal(t *testing.T, promURL string, since time.Time) float64 {
	t.Helper()
	query := func(q string) (float64, bool) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, promURL+"/api/v1/query?query="+url.QueryEscape(q), nil) //nolint:gosec // test URL from the environment
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req) //nolint:gosec // test URL from the environment
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		var body struct {
			Data struct {
				Result []struct {
					Value [2]any `json:"value"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if len(body.Data.Result) == 0 {
			return 0, false
		}
		v, _ := body.Data.Result[0].Value[1].(string)
		f, err := strconv.ParseFloat(v, 64)
		return f, err == nil
	}
	const series = "sum(workers_thresholds_notified_total)"
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		if at, ok := query("min(timestamp(workers_thresholds_notified_total))"); ok && at > float64(since.UnixMilli())/1000 {
			if v, ok := query(series); ok {
				return v
			}
		}
	}
	t.Fatal("Prometheus hasn't scraped the workers' workers_thresholds_notified_total in 20 s")
	return 0
}

func TestIntegrationHistory(t *testing.T) {
	s := integrationStack(t)
	patient, _, device := s.testPatient(t)
	srv := s.apiServer(t)
	// A day of 1 Hz frames, heart rate 60 in the first half and 80 after.
	end := time.Now().UTC().Truncate(time.Minute)
	start := end.Add(-24 * time.Hour)
	if _, err := s.db.Exec(t.Context(), `
		INSERT INTO telemetry (sent_at, ingested_at, device_id, patient_id, seq, heart_rate_bpm, spo2_percent)
		SELECT $1::timestamptz + i * interval '1 second', $1::timestamptz + i * interval '1 second', $2, $3, i,
			CASE WHEN i < 43200 THEN 60 ELSE 80 END, 97
		FROM generate_series(0, 86399) AS i`, start, device, patient); err != nil {
		t.Fatal(err)
	}
	var out struct {
		BucketSeconds int64 `json:"bucket_seconds"`
		Points        []HistoryPoint
	}
	q := "?from=" + url.QueryEscape(start.Format(time.RFC3339)) + "&to=" + url.QueryEscape(end.Format(time.RFC3339))
	began := time.Now()
	code := call(t, srv, "uid-v", "GET", "/v1/patients/"+patient+"/telemetry"+q, "", &out)
	took := time.Since(began)
	if code != 200 || out.BucketSeconds != 60 || len(out.Points) != 1440 {
		t.Fatalf("24 h history = %d, %d s buckets, %d points; want 1-minute buckets, 1440 points", code, out.BucketSeconds, len(out.Points))
	}
	first, last := out.Points[0], out.Points[len(out.Points)-1]
	if first.Count != 60 || first.HeartRate.Avg != 60 || last.HeartRate.Avg != 80 || first.SpO2.Max != 97 || first.Temperature != nil {
		t.Errorf("first and last points = %+v, %+v", first, last)
	}
	// Dashboard #3: 24 hours of history loads in under a second.
	if took > time.Second {
		t.Errorf("24 h of history took %v, want under 1 s", took)
	}
	t.Logf("24 h of history (86,400 frames, 1,440 buckets) in %v", took)

	// Buckets start at from, even off the minute: two full minutes, no
	// partial buckets either side.
	off := start.Add(30 * time.Second)
	q = "?bucket=1m&from=" + url.QueryEscape(off.Format(time.RFC3339)) + "&to=" + url.QueryEscape(off.Add(2*time.Minute).Format(time.RFC3339))
	if code := call(t, srv, "uid-v", "GET", "/v1/patients/"+patient+"/telemetry"+q, "", &out); code != 200 ||
		len(out.Points) != 2 || !out.Points[0].T.Equal(off) || out.Points[0].Count != 60 || out.Points[1].Count != 60 {
		t.Errorf("2 min from %v by 1m = %d %+v, want two full buckets starting at from", off, code, out.Points)
	}

	// Backend #40: by receipt time, the 7-day query uses the (patient_id,
	// sent_at) index, bounded above too.
	weekFrom := end.Add(-7 * 24 * time.Hour)
	plan := explain(t, s, historyQuery(true), patient, 15*time.Minute, weekFrom, end, end.Add(5*time.Minute))
	t.Logf("7 d plan by receipt time:\n%s", plan)
	if !strings.Contains(plan, "telemetry_patient_time_idx") {
		t.Errorf("the query by receipt time doesn't use the patient time index")
	}
	bounded := false
	for line := range strings.Lines(plan) {
		bounded = bounded || strings.Contains(line, "Index Cond") && strings.Contains(line, "sent_at <")
	}
	if !bounded {
		t.Errorf("the query by receipt time doesn't bound sent_at above in its index condition")
	}
}

// explain returns the query plan for query with args, with sequential scans
// off: the test's patient is nearly all of these chunks, so once they're
// analyzed a scan of the whole chunk can be cheapest, and the plan would say
// nothing about whether the index can take the query's bounds.
func explain(t *testing.T, s stack, query string, args ...any) string {
	t.Helper()
	tx, err := s.db.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(t.Context(), "SET LOCAL enable_seqscan = off"); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(t.Context(), "EXPLAIN "+query, args...)
	if err != nil {
		t.Fatal(err)
	}
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return strings.Join(lines, "\n")
}

// Backend #40: up to now (no to), a history is the frames received by now;
// with to given, the frames sent before it.
func TestIntegrationHistoryUpToNowByReceipt(t *testing.T) {
	s := integrationStack(t)
	patient, _, device := s.testPatient(t)
	srv := s.apiServer(t)
	now := time.Now().UTC().Truncate(time.Second)
	for i, f := range []struct {
		sent, ingested time.Duration // from now
		hr             float64
	}{
		{-60 * time.Second, -59 * time.Second, 70}, // an ordinary frame: in both
		{-30 * time.Second, time.Hour, 100},        // received after the request: only with to
		{2 * time.Minute, -10 * time.Second, 90},   // a device clock 2 minutes fast: only up to now
		{10 * time.Minute, -10 * time.Second, 200}, // past the 5 min skew limit (rejected on ingest): in neither
	} {
		if _, err := s.db.Exec(t.Context(), `
			INSERT INTO telemetry (sent_at, ingested_at, device_id, patient_id, seq, heart_rate_bpm)
			VALUES ($1, $2, $3, $4, $5, $6)`, now.Add(f.sent), now.Add(f.ingested), device, patient, i, f.hr); err != nil {
			t.Fatal(err)
		}
	}
	from := url.QueryEscape(now.Add(-5 * time.Minute).Format(time.RFC3339))
	for _, c := range []struct {
		name, query string
		count       int64
		avg, max    float64
	}{
		{"up to now", "?bucket=1h&from=" + from, 2, 80, 90},
		{"to given", "?bucket=1h&from=" + from + "&to=" + url.QueryEscape(now.Add(time.Second).Format(time.RFC3339)), 2, 85, 100},
	} {
		var out struct {
			To     time.Time
			Points []HistoryPoint
		}
		before := time.Now()
		code := call(t, srv, "uid-v", "GET", "/v1/patients/"+patient+"/telemetry"+c.query, "", &out)
		if c.name == "up to now" && (out.To.Before(before.Truncate(time.Second)) || out.To.After(time.Now())) {
			t.Errorf("up to now: the reply's to is %v, want the server's now, from %v", out.To, before)
		}
		if code != 200 || len(out.Points) != 1 {
			t.Errorf("%s: %d, %+v; want one bucket", c.name, code, out.Points)
			continue
		}
		p := out.Points[0]
		if p.Count != c.count || p.HeartRate == nil || p.HeartRate.Avg != c.avg || p.HeartRate.Max != c.max {
			t.Errorf("%s: %d frames, heart rate %+v; want %d, average %v, max %v", c.name, p.Count, p.HeartRate, c.count, c.avg, c.max)
		}
	}
}

func TestIntegrationLiveFeed(t *testing.T) {
	s := integrationStack(t)
	patient, ward, device := s.testPatient(t)
	// The running workers get the frames too (#106).
	workerstest.ForgetDevices(t, s.env, device)
	srv := s.apiServer(t)
	ws, resp, err := websocket.Dial(t.Context(), "ws"+strings.TrimPrefix(srv.URL, "http")+"/v1/live", nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.CloseNow() })
	sendReq(t, ws, authReq(token(t, "uid-v")))
	readEvent(t, ws)
	sendReq(t, ws, subscribeReq(nil, []string{ward}))
	if ev := readEvent(t, ws); len(ev.GetSubscribed().GetPatientIds()) != 1 || ev.GetSubscribed().GetPatientIds()[0] != patient {
		t.Fatalf("subscribing to the test ward covers %v, want only the test patient", ev.GetSubscribed().GetPatientIds())
	}

	produce := func(topic string, m proto.Message) {
		t.Helper()
		b, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.kafka.ProduceSync(t.Context(), &kgo.Record{Topic: topic, Key: []byte(patient), Value: b}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	// The feed starts at the end of each partition once it has fetched, so
	// produce until a frame comes through.
	events := make(chan *pulsesyncv1.LiveEvent, 100)
	go func() {
		for {
			_, b, err := ws.Read(t.Context())
			if err != nil {
				close(events)
				return
			}
			var ev pulsesyncv1.LiveEvent
			if protojson.Unmarshal(b, &ev) == nil {
				events <- &ev
			}
		}
	}()
	next := func(d time.Duration) *pulsesyncv1.LiveEvent {
		select {
		case ev := <-events:
			return ev
		case <-time.After(d):
			return nil
		}
	}
	other, _, otherDevice := s.testPatient(t)
	workerstest.ForgetDevices(t, s.env, otherDevice)
	var got *pulsesyncv1.LiveEvent
	for seq := uint32(1); got == nil && seq <= 50; seq++ {
		o := liveFrame(other, seq) // not subscribed
		o.DeviceId = otherDevice
		produce(telemetryTopic, o)
		f := liveFrame(patient, seq)
		f.DeviceId = device
		produce(telemetryTopic, f)
		got = next(200 * time.Millisecond)
	}
	if got.GetTelemetry().GetPatientId() != patient {
		t.Fatalf("first live event = %v, want a frame for the test patient", got)
	}
	// Drain the frames still in flight, then an alert produced twice (a
	// republished trigger) arrives once.
	for drained := next(500 * time.Millisecond); drained != nil; drained = next(500 * time.Millisecond) {
		if drained.GetTelemetry().GetPatientId() != patient {
			t.Errorf("got a %v event, want only the test patient's frames", drained)
		}
	}
	alert := &pulsesyncv1.Alert{AlertId: fmt.Sprintf("it%08x", rand.Uint32()), PatientId: patient, //nolint:gosec // not security-sensitive
		Metric: pulsesyncv1.Metric_METRIC_SPO2, Severity: pulsesyncv1.Severity_SEVERITY_CRITICAL, Value: 84, Threshold: 90}
	s.alertKey().Sign(alert)
	produce(alertsTopic, alert)
	produce(alertsTopic, alert)
	produce(deviceStatusTopic, &pulsesyncv1.DeviceStatus{DeviceId: device, State: pulsesyncv1.DeviceState_DEVICE_STATE_DISCONNECTED})
	var kinds []string
	for ev := next(3 * time.Second); ev != nil; ev = next(time.Second) {
		switch {
		case ev.GetAlert() != nil:
			kinds = append(kinds, "alert")
		case ev.GetDeviceStatus() != nil:
			kinds = append(kinds, "status")
		case ev.GetTelemetry().GetPatientId() != patient:
			t.Errorf("got a frame for %s, which isn't subscribed", ev.GetTelemetry().GetPatientId())
		}
	}
	if strings.Join(kinds, ",") != "alert,status" {
		t.Errorf("events after the alert = %v, want one alert then the device status", kinds)
	}
}

// TestIntegrationAlertConditionsOnTheLiveFeed is #36's acceptance test,
// against the workers container: a critical frame opens a condition, which
// an API started afterwards reports in its ack to a subscribe, and closing
// it reaches the live client as an AlertCleared within about a second. The
// condition's close time is brought forward rather than waiting out the 60 s
// clear time.
func TestIntegrationAlertConditionsOnTheLiveFeed(t *testing.T) {
	s := integrationStack(t)
	if s.redisAddr == "" {
		t.Skip("WORKERS_TEST_REDIS_ADDR isn't set; can't bring the condition's close forward")
	}
	rdb := redis.NewClient(&redis.Options{Addr: s.redisAddr, Password: s.redisPassword})
	t.Cleanup(func() { _ = rdb.Close() })
	patient, _, device := s.testPatient(t)
	conditionKey := "alert:{" + patient + "}:spo2:critical:0s"
	t.Cleanup(func() {
		_ = rdb.Del(context.Background(), conditionKey).Err()
		_ = rdb.ZRem(context.Background(), "alert-conditions", conditionKey).Err()
	})
	// The running workers get the frames too (#106). Registered after the
	// condition's cleanup, so that runs once they've caught up.
	workerstest.ForgetDevices(t, s.env, device)

	// Open the condition, and wait for its alert.
	ends, err := kadm.NewClient(s.kafka).ListEndOffsets(t.Context(), alertsTopic)
	if err != nil {
		t.Fatal(err)
	}
	from := map[string]map[int32]kgo.Offset{alertsTopic: {}}
	ends.Each(func(o kadm.ListedOffset) { from[alertsTopic][o.Partition] = kgo.NewOffset().At(o.Offset) })
	alerts, err := kgo.NewClient(append(slices.Clip(s.auth), kgo.SeedBrokers(s.brokers...), kgo.ConsumePartitions(from))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(alerts.Close)
	f := liveFrame(patient, 1)
	f.DeviceId, f.Spo2Percent = device, proto.Float64(84)
	b, err := proto.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.kafka.ProduceSync(t.Context(), &kgo.Record{Topic: telemetryTopic, Key: []byte(patient), Value: b}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	var opened *pulsesyncv1.Alert
	for deadline := time.Now().Add(10 * time.Second); opened == nil && time.Now().Before(deadline); {
		ctx, cancel := context.WithDeadline(t.Context(), deadline)
		fetches := alerts.PollFetches(ctx)
		cancel()
		fetches.EachRecord(func(r *kgo.Record) {
			var a pulsesyncv1.Alert
			if proto.Unmarshal(r.Value, &a) == nil && a.GetPatientId() == patient {
				opened = &a
			}
		})
	}
	if opened == nil {
		t.Fatal("no alert for the critical frame within 10 s")
	}

	// An API started now finds the condition open, and a subscribe reports it
	// before any event.
	srv := s.apiServer(t)
	ws, resp, err := websocket.Dial(t.Context(), "ws"+strings.TrimPrefix(srv.URL, "http")+"/v1/live", nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.CloseNow() })
	sendReq(t, ws, authReq(token(t, "uid-v")))
	readEvent(t, ws)
	sendReq(t, ws, subscribeReq([]string{patient}, nil))
	ack := readEvent(t, ws).GetSubscribed()
	if open := ack.GetOpenAlerts(); len(open) != 1 || open[0].GetAlertId() != opened.GetAlertId() {
		t.Fatalf("ack = %v, want the open alert %s", ack, opened.GetAlertId())
	}

	// Close it now: the workers' closer takes conditions past their close time.
	forced := time.Now()
	if err := rdb.ZAddXX(t.Context(), "alert-conditions", redis.Z{Score: 0, Member: conditionKey}).Err(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var cleared *pulsesyncv1.AlertCleared
	for cleared == nil {
		_, b, err := ws.Read(ctx)
		if err != nil {
			t.Fatalf("no AlertCleared within 5 s of the close time: %v", err)
		}
		var ev pulsesyncv1.LiveEvent
		if err := protojson.Unmarshal(b, &ev); err != nil {
			t.Fatal(err)
		}
		cleared = ev.GetAlertCleared()
	}
	received := time.Now()
	closedAt := cleared.GetClearedAt().AsTime()
	t.Logf("closed %v after the close time; on the live feed %v after the workers closed it",
		closedAt.Sub(forced).Round(time.Millisecond), received.Sub(closedAt).Round(time.Millisecond))
	if cleared.GetAlertId() != opened.GetAlertId() || cleared.GetPatientId() != patient ||
		cleared.GetMetric() != pulsesyncv1.Metric_METRIC_SPO2 || cleared.GetSeverity() != pulsesyncv1.Severity_SEVERITY_CRITICAL || cleared.Window != nil {
		t.Errorf("cleared = %v, want the condition of alert %s", cleared, opened.GetAlertId())
	}
	// Measured on this clock alone: Redis's, which dates the clear, may be
	// off from it (as on WSL after the host sleeps). The workers look every
	// 250 ms, so a second after that is the issue's "about a second".
	if d := received.Sub(forced); d > 1250*time.Millisecond {
		t.Errorf("the clear reached the live feed %v after the close time, want within the workers' 250 ms interval and a second", d)
	}
	sendReq(t, ws, subscribeReq([]string{patient}, nil))
	for {
		ev := readEvent(t, ws)
		if ev.GetSubscribed() != nil {
			if open := ev.GetSubscribed().GetOpenAlerts(); len(open) != 0 {
				t.Errorf("after the clear the ack reports %v open, want none", open)
			}
			break
		}
	}
}

// TestIntegrationContainerRefusesBadTokens checks the api container (not the
// in-process handlers) answers through Kong and checks tokens against the
// real Firebase project's keys: a token signed by any other key gets 401, and
// so does a device's fleet key, which only Kong's telemetry route accepts.
func TestIntegrationContainerRefusesBadTokens(t *testing.T) {
	s := integrationStack(t)
	if s.apiURL == "" {
		t.Skip("API_TEST_URL isn't set")
	}
	if s.fleetKey == "" {
		t.Fatal("infra/.env has no SIM_FLEET_API_KEY; run `make up`")
	}
	for name, header := range map[string][2]string{
		"no token":          {},
		"forged token":      {"Authorization", "Bearer " + token(t, "uid-c")},
		"non-Bearer scheme": {"Authorization", "apikey not-a-user-token"},
		"fleet key header":  {"apikey", s.fleetKey},
	} {
		// POST reaches the API too (#9), not just Kong's 404 for an unrouted method.
		for _, route := range [][2]string{{http.MethodGet, "/v1/me"}, {http.MethodPost, "/v1/me/fcm-tokens"}} {
			req, err := http.NewRequestWithContext(t.Context(), route[0], s.apiURL+route[1], strings.NewReader(`{"token": "x", "platform": "android"}`))
			if err != nil {
				t.Fatal(err)
			}
			if header[0] != "" {
				req.Header.Set(header[0], header[1])
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusUnauthorized {
				t.Errorf("%s: %s %s = %d, want 401", name, route[0], route[1], resp.StatusCode)
			}
		}
	}
}

// TestIntegrationKongCORS checks Kong answers the dashboard's preflights for
// the API only for the configured origins (DASHBOARD_ORIGINS), and that the
// API's own answers carry the CORS headers the dashboard needs to read them.
func TestIntegrationKongCORS(t *testing.T) {
	s := integrationStack(t)
	if s.apiURL == "" {
		t.Skip("API_TEST_URL isn't set")
	}
	allowed := s.dashboardOrigins[0]
	cors := func(method, origin string) (int, http.Header) {
		t.Helper()
		path := "/v1/me"
		if method == http.MethodOptions {
			path = "/v1/patients/sim-pat-00001/thresholds/spo2/critical"
		}
		req, err := http.NewRequestWithContext(t.Context(), method, s.apiURL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Origin", origin)
		if method == http.MethodOptions {
			req.Header.Set("Access-Control-Request-Method", http.MethodPut)
			req.Header.Set("Access-Control-Request-Headers", "authorization,content-type")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode, resp.Header
	}

	code, header := cors(http.MethodOptions, allowed)
	for h, want := range map[string]string{
		"Access-Control-Allow-Origin":  allowed,
		"Access-Control-Allow-Methods": "GET,POST,PUT,DELETE",
		"Access-Control-Allow-Headers": "Authorization,Content-Type",
	} {
		if got := header.Get(h); got != want {
			t.Errorf("preflight from %s: %s = %q, want %q", allowed, h, got, want)
		}
	}
	if code != http.StatusOK {
		t.Errorf("preflight from %s = %d, want 200", allowed, code)
	}
	for _, origin := range []string{"http://evil.example", allowed + "0"} {
		if slices.Contains(s.dashboardOrigins, origin) {
			continue
		}
		if _, header := cors(http.MethodOptions, origin); header.Get("Access-Control-Allow-Origin") != "" {
			t.Errorf("preflight from %s: Access-Control-Allow-Origin = %q, want none", origin, header.Get("Access-Control-Allow-Origin"))
		}
	}

	// A request without a token reaches the API, whose 401 the dashboard
	// can only read with the CORS headers.
	code, header = cors(http.MethodGet, allowed)
	if code != http.StatusUnauthorized {
		t.Errorf("GET from %s without a token = %d, want 401", allowed, code)
	}
	if got := header.Get("Access-Control-Allow-Origin"); got != allowed {
		t.Errorf("GET from %s: Access-Control-Allow-Origin = %q, want %q", allowed, got, allowed)
	}
	if got := header.Get("Access-Control-Expose-Headers"); !strings.Contains(got, "Retry-After") {
		t.Errorf("GET from %s: Access-Control-Expose-Headers = %q, want Retry-After in it", allowed, got)
	}
	if got := header.Values("Vary"); !slices.Contains(strings.Split(strings.ReplaceAll(strings.Join(got, ","), " ", ""), ","), "Origin") {
		t.Errorf("GET from %s: Vary = %q, want Origin", allowed, got)
	}
}

// TestIntegrationKongLiveFeed checks Kong relays the live feed's WebSocket
// upgrade to the api container, which then checks the first message's token.
func TestIntegrationKongLiveFeed(t *testing.T) {
	s := integrationStack(t)
	if s.apiURL == "" {
		t.Skip("API_TEST_URL isn't set")
	}
	ws, resp, err := websocket.Dial(t.Context(), "ws"+strings.TrimPrefix(s.apiURL, "http")+"/v1/live", nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.CloseNow() })
	sendReq(t, ws, authReq(token(t, "uid-c")))
	if _, _, err := ws.Read(t.Context()); websocket.CloseStatus(err) != 4401 {
		t.Errorf("a forged token through Kong: read = %v, want close 4401", err)
	}

	// Kong rewrites Host, so the API's origin check rests on
	// API_LIVE_ORIGINS alone: a browser elsewhere is refused before auth.
	for origin, want := range map[string]int{
		"http://" + s.liveOrigins[0]: http.StatusSwitchingProtocols,
		"http://evil.example":        http.StatusForbidden,
	} {
		ws, resp, err := websocket.Dial(t.Context(), "ws"+strings.TrimPrefix(s.apiURL, "http")+"/v1/live",
			&websocket.DialOptions{HTTPHeader: http.Header{"Origin": {origin}}})
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		if ws != nil {
			_ = ws.CloseNow()
		}
		if resp == nil {
			t.Fatalf("upgrade from %s: %v", origin, err)
		}
		if resp.StatusCode != want {
			t.Errorf("upgrade from %s through Kong = %d, want %d", origin, resp.StatusCode, want)
		}
	}
}

// Backend #40: by receipt time, a frame received just before to, sent the
// whole skew later (as far ahead as persist allows), is in. One received at
// to is out, though sent within the bound; one sent at to plus the skew is
// out, though received before to (persist rejects it anyway).
func TestIntegrationHistoryByReceiptBoundaries(t *testing.T) {
	s := integrationStack(t)
	patient, _, device := s.testPatient(t)
	to := time.Now().UTC().Truncate(time.Second)
	const skew = 5 * time.Minute
	ms := time.Millisecond
	for i, f := range []struct {
		sent, ingested time.Time
		hr             float64
	}{
		{to.Add(skew - ms), to.Add(-ms), 70}, // in
		{to.Add(skew - ms), to, 200},         // received at to: out by ingested_at
		{to.Add(skew), to.Add(-ms), 150},     // sent at to plus the skew: out by sent_at
	} {
		if _, err := s.db.Exec(t.Context(), `
			INSERT INTO telemetry (sent_at, ingested_at, device_id, patient_id, seq, heart_rate_bpm)
			VALUES ($1, $2, $3, $4, $5, $6)`, f.sent, f.ingested, device, patient, i, f.hr); err != nil {
			t.Fatal(err)
		}
	}
	points, err := newStore(s.db).history(t.Context(), patient, to.Add(-time.Minute), to, time.Hour, true, skew)
	if err != nil {
		t.Fatal(err)
	}
	if len(points) != 1 || points[0].Count != 1 || points[0].HeartRate.Max != 70 {
		t.Errorf("history by receipt time = %+v, want just the frame received before to", points)
	}
}
