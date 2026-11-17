package api

import (
	"context"
	"fmt"
	"math/rand/v2"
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
	first := "2026-11-16T09:30:00.250Z"
	batch := `{"receipts": [` + receiptJSON(a1, first, "foreground") + `, ` +
		receiptJSON(a1, "2026-11-16T09:30:05Z", "background") + `, ` + // same alert again in the batch
		receiptJSON("not-an-alert", first, "foreground") + `]}`
	if code := post(alice, batch); code != 204 {
		t.Fatalf("POST a batch = %d, want 204", code)
	}
	// Reported again later (the background handler and the app both send):
	// the first received_at stays.
	if code := post(alice, `{"receipts": [`+receiptJSON(a1, "2026-11-16T09:31:00Z", "background")+`, `+receiptJSON(a2, first, "background")+`]}`); code != 204 {
		t.Fatalf("POST a repeat = %d, want 204", code)
	}
	// Another user's receipt for the same alert is theirs.
	if code := post(bob, `{"receipts": [`+receiptJSON(a1, "2026-11-16T09:30:01Z", "foreground")+`]}`); code != 204 {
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
		alice + "/" + a1: {time.Date(2026, 11, 16, 9, 30, 0, 250e6, time.UTC), "foreground"},
		alice + "/" + a2: {time.Date(2026, 11, 16, 9, 30, 0, 250e6, time.UTC), "background"},
		bob + "/" + a1:   {time.Date(2026, 11, 16, 9, 30, 1, 0, time.UTC), "foreground"},
	}
	if len(got) != len(want) {
		t.Errorf("stored %v, want %v", got, want)
	}
	for k, w := range want {
		if g, ok := got[k]; !ok || !g.at.Equal(w.at) || g.delivery != w.delivery {
			t.Errorf("%s = %+v, want %+v", k, got[k], w)
		}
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
