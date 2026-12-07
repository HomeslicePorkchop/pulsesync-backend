package api

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestIntegrationAlertReceipts checks POST /v1/me/alert-receipts (#52)
// against the real database: receipts are kept per user and alert, the
// first received_at wins, IDs that can't be alerts are ignored with a 204,
// and a malformed batch gets 400.
func TestIntegrationAlertReceipts(t *testing.T) {
	s := integrationStack(t)
	alice, bob := s.testStaff(t), s.testStaff(t)
	srv := s.apiServerFor(t, fixedStaff{alice: viewer, bob: clinician})
	a1, a2 := fmt.Sprintf("%032x", rand.Uint64()), fmt.Sprintf("%032x", rand.Uint64()) //nolint:gosec // not security-sensitive
	t.Cleanup(func() {
		_, _ = s.db.Exec(context.Background(), `DELETE FROM alert_receipts WHERE user_id = ANY($1)`, []string{alice, bob})
	})
	post := func(uid, body string) int {
		t.Helper()
		return call(t, srv, uid, "POST", "/v1/me/alert-receipts", body, nil)
	}
	// Times just before now, as a phone reports them (receipts far from
	// the server's clock are ignored).
	base := time.Now().UTC().Truncate(time.Millisecond).Add(-time.Hour)
	at := func(d time.Duration) string { return base.Add(d).Format(time.RFC3339Nano) }
	// In the batch, a1's first copy is the *later* time: the first reported
	// wins, not the earliest.
	batch := `{"receipts": [` + receiptJSON(a1, at(5*time.Second), "background") + `, ` +
		receiptJSON(a1, at(0), "foreground") + `, ` +
		receiptJSON("not-an-alert", at(0), "foreground") + `]}`
	if code := post(alice, batch); code != 204 {
		t.Fatalf("POST a batch = %d, want 204", code)
	}
	// Reported again later with an earlier time (the background handler and
	// the app both send): the first report stays.
	if code := post(alice, `{"receipts": [`+receiptJSON(a1, at(-time.Minute), "foreground")+`, `+receiptJSON(a2, at(0), "background")+`]}`); code != 204 {
		t.Fatalf("POST a repeat = %d, want 204", code)
	}
	// Another user's receipt for the same alert is theirs.
	if code := post(bob, `{"receipts": [`+receiptJSON(a1, at(time.Second), "foreground")+`]}`); code != 204 {
		t.Fatalf("POST as Bob = %d, want 204", code)
	}

	type row struct {
		at       time.Time
		delivery string
	}
	got := map[string]row{}
	rows, err := s.db.Query(t.Context(), `SELECT user_id, alert_id, received_at, delivery FROM alert_receipts WHERE user_id = ANY($1)`, []string{alice, bob})
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var uid, id string
		var r row
		if err := rows.Scan(&uid, &id, &r.at, &r.delivery); err != nil {
			t.Fatal(err)
		}
		got[uid+"/"+id] = r
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := map[string]row{
		alice + "/" + a1: {base.Add(5 * time.Second), "background"},
		alice + "/" + a2: {base, "background"},
		bob + "/" + a1:   {base.Add(time.Second), "foreground"},
	}
	if len(got) != len(want) {
		t.Errorf("stored %v, want %v", got, want)
	}
	for k, w := range want {
		if g, ok := got[k]; !ok || !g.at.Equal(w.at) || g.delivery != w.delivery {
			t.Errorf("%s = %+v, want %+v", k, got[k], w)
		}
	}
	first := at(0)

	// A receipt far in the past is ignored, not stored and not rejected.
	old := fmt.Sprintf("%032x", rand.Uint64()) //nolint:gosec // not security-sensitive
	if code := post(alice, `{"receipts": [`+receiptJSON(old, "2020-01-01T00:00:00Z", "foreground")+`]}`); code != 204 {
		t.Errorf("a receipt from 2020 = %d, want 204", code)
	}
	var kept int
	if err := s.db.QueryRow(t.Context(), `SELECT count(*) FROM alert_receipts WHERE alert_id = $1`, old).Scan(&kept); err != nil || kept != 0 {
		t.Errorf("a receipt from 2020 was stored (%d, %v), want it ignored", kept, err)
	}

	for name, c := range map[string]struct {
		uid, body string
		want      int
	}{
		"malformed":       {alice, `{"receipts": [{"alert_id": "x"}]}`, 400},
		"bad timestamp":   {alice, `{"receipts": [` + receiptJSON(a1, "yesterday", "foreground") + `]}`, 400},
		"no token":        {"", `{"receipts": []}`, 401},
		"not on staff":    {"uid-nobody", `{"receipts": []}`, 403},
		"an empty batch":  {alice, `{"receipts": []}`, 204},
		"all unknown IDs": {alice, `{"receipts": [` + receiptJSON("x", first, "foreground") + `]}`, 204},
	} {
		if code := post(c.uid, c.body); code != c.want {
			t.Errorf("%s: %d, want %d", name, code, c.want)
		}
	}
}

// TestIntegrationAlertReceiptsAreCapped checks a user over the hourly cap
// gets 429 with Retry-After, which the app retries, and nothing is stored.
func TestIntegrationAlertReceiptsAreCapped(t *testing.T) {
	s := integrationStack(t)
	uid := s.testStaff(t)
	srv := s.apiServerFor(t, fixedStaff{uid: viewer})
	t.Cleanup(func() {
		_, _ = s.db.Exec(context.Background(), `DELETE FROM alert_receipts WHERE user_id = $1`, uid)
	})
	// The hour's quota, less one.
	if _, err := s.db.Exec(t.Context(), `INSERT INTO alert_receipts (user_id, alert_id, received_at, delivery)
		SELECT $1, lpad(to_hex(n), 32, '0'), now(), 'foreground' FROM generate_series(1, $2) n`, uid, maxReceiptsPerHour-1); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	two := `{"receipts": [` + receiptJSON(fmt.Sprintf("%032x", rand.Uint64()), now, "foreground") + `, ` + //nolint:gosec // not security-sensitive
		receiptJSON(fmt.Sprintf("%032x", rand.Uint64()), now, "foreground") + `]}` //nolint:gosec // not security-sensitive
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/v1/me/alert-receipts", strings.NewReader(two))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token(t, uid))
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") != "60" {
		t.Errorf("a batch over the cap = %d, Retry-After %q; want 429, 60", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	var n int
	if err := s.db.QueryRow(t.Context(), `SELECT count(*) FROM alert_receipts WHERE user_id = $1`, uid).Scan(&n); err != nil || n != maxReceiptsPerHour-1 {
		t.Errorf("stored %d receipts (%v), want none added over the cap", n, err)
	}
	one := `{"receipts": [` + receiptJSON(fmt.Sprintf("%032x", rand.Uint64()), now, "foreground") + `]}` //nolint:gosec // not security-sensitive
	if code := call(t, srv, uid, "POST", "/v1/me/alert-receipts", one, nil); code != 204 {
		t.Errorf("a batch up to the cap = %d, want 204", code)
	}
}

// TestIntegrationReceiptsJoinHops checks a stored receipt comes back with its
// alert's sent_at and dispatched_at from alert_hops (#11), for the latency
// metrics; one with no hops row has none; and a repeat isn't returned, so
// it isn't measured twice.
func TestIntegrationReceiptsJoinHops(t *testing.T) {
	s := integrationStack(t)
	uid := s.testStaff(t)
	timed, untimed := fmt.Sprintf("%032x", rand.Uint64()), fmt.Sprintf("%032x", rand.Uint64()) //nolint:gosec // not security-sensitive
	received := time.Now().UTC().Truncate(time.Microsecond)
	sent, dispatched := received.Add(-3*time.Second), received.Add(-time.Second)
	if _, err := s.db.Exec(t.Context(), `INSERT INTO alert_hops (alert_id, sent_at, dispatched_at) VALUES ($1, $2, $3)`, timed, sent, dispatched); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = s.db.Exec(ctx, `DELETE FROM alert_receipts WHERE user_id = $1`, uid)
		_, _ = s.db.Exec(ctx, `DELETE FROM alert_hops WHERE alert_id = $1`, timed)
	})
	st := newStore(s.apiDB)
	batch := []Receipt{{AlertID: timed, ReceivedAt: received, Delivery: "foreground"}, {AlertID: untimed, ReceivedAt: received, Delivery: "background"}}
	stored, err := st.storeReceipts(t.Context(), uid, batch)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]storedReceipt{}
	for _, r := range stored {
		got[r.AlertID] = r
	}
	if len(got) != 2 {
		t.Fatalf("stored %+v, want both receipts", stored)
	}
	if r := got[timed]; r.SentAt == nil || !r.SentAt.Equal(sent) || r.DispatchedAt == nil || !r.DispatchedAt.Equal(dispatched) || !r.ReceivedAt.Equal(received) {
		t.Errorf("the timed receipt = %+v, want sent_at %v and dispatched_at %v", r, sent, dispatched)
	}
	if r := got[untimed]; r.SentAt != nil || r.DispatchedAt != nil {
		t.Errorf("a receipt with no hops row = %+v, want no hops", r)
	}
	again, err := st.storeReceipts(t.Context(), uid, batch)
	if err != nil || len(again) != 0 {
		t.Errorf("a repeat returned %+v, %v; want nothing new", again, err)
	}
}
