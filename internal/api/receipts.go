package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	// maxReceipts bounds one POST /v1/me/alert-receipts; the app sends at
	// most this many at a time.
	maxReceipts = 100
	// maxReceiptsPerHour bounds what one user can add in an hour, so a
	// stolen token or a buggy app can't fill the database (any alert ID in
	// the right format is accepted). An experiment run of 1,000 alerts fits.
	// Over it, the batch gets 429 and the app tries again later.
	maxReceiptsPerHour = 2000
	// receiptsBefore and receiptsAfter bound a plausible received_at,
	// around the server's clock: older receipts, or ones from a phone
	// whose clock is far ahead, are ignored rather than skewing results.
	receiptsBefore = 7 * 24 * time.Hour
	receiptsAfter  = 5 * time.Minute
)

// errTooManyReceipts means the user is over maxReceiptsPerHour: 429.
var errTooManyReceipts = errors.New("too many alert receipts")

// alertIDPattern is the stream workers' alert IDs: 16 bytes of HMAC, in
// hex. Anything else can't be an alert, so its receipt is ignored.
var alertIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

// Receipt is when one alert reached the signed-in user's phone (#52):
// received_at is the phone's clock, and delivery says whether the push
// reached the running app (foreground) or FCM's background handler, whose
// time includes starting the app's code.
type Receipt struct {
	AlertID    string
	ReceivedAt time.Time
	Delivery   string
}

// receiptsBody is the body of POST /v1/me/alert-receipts. Pointers tell a
// missing field from an empty one.
type receiptsBody struct {
	Receipts []struct {
		AlertID    *string `json:"alert_id"`
		ReceivedAt *string `json:"received_at"`
		Delivery   *string `json:"delivery"`
	} `json:"receipts"`
}

// parseReceipts decodes a batch of receipts. A malformed body or receipt is
// an error, safe to show to the client, and the app then drops the batch
// for good; so a receipt for something that can't be an alert, or with a
// received_at outside receiptsBefore and receiptsAfter of now, isn't one,
// and is left out instead (ignored reports how many were). Its errors never
// depend on whether an alert exists.
func parseReceipts(r io.Reader, now time.Time) (receipts []Receipt, ignored int, err error) {
	var body receiptsBody
	if err := decodeStrict(r, &body, "receipts"); err != nil {
		return nil, 0, err
	}
	if len(body.Receipts) > maxReceipts {
		return nil, 0, fmt.Errorf("send at most %d receipts at a time", maxReceipts)
	}
	for i, rc := range body.Receipts {
		if rc.AlertID == nil || rc.ReceivedAt == nil || rc.Delivery == nil {
			return nil, 0, fmt.Errorf("receipt %d: alert_id, received_at and delivery are required", i)
		}
		at, err := time.Parse(time.RFC3339Nano, *rc.ReceivedAt)
		if err != nil {
			return nil, 0, fmt.Errorf("receipt %d: received_at must be an RFC 3339 time such as 2026-11-16T09:30:00.250Z", i)
		}
		if *rc.Delivery != "foreground" && *rc.Delivery != "background" {
			return nil, 0, fmt.Errorf("receipt %d: delivery must be foreground or background", i)
		}
		if !alertIDPattern.MatchString(*rc.AlertID) || at.Before(now.Add(-receiptsBefore)) || at.After(now.Add(receiptsAfter)) {
			ignored++
			continue
		}
		receipts = append(receipts, Receipt{AlertID: *rc.AlertID, ReceivedAt: at.UTC(), Delivery: *rc.Delivery})
	}
	return receipts, ignored, nil
}

// storeReceipts records uid's receipts, keeping the first received_at per
// alert: a repeat is ignored. It returns how many were new, or
// errTooManyReceipts if they'd take uid past maxReceiptsPerHour in the last
// hour. One user's batches are counted and stored one at a time, under a
// per-user lock, so concurrent requests can't all pass the count before any
// of them inserts.
func (s *store) storeReceipts(ctx context.Context, uid string, receipts []Receipt) (int64, error) {
	if len(receipts) == 0 {
		return 0, nil
	}
	var stored int64
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('pulsesync.receipts:' || $1, 0))`, uid); err != nil {
			return err
		}
		var recent int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM alert_receipts
			WHERE user_id = $1 AND reported_at > now() - interval '1 hour'`, uid).Scan(&recent); err != nil {
			return fmt.Errorf("count receipts: %w", err)
		}
		if recent+len(receipts) > maxReceiptsPerHour {
			return errTooManyReceipts
		}
		var err error
		stored, err = insertReceipts(ctx, tx, uid, receipts)
		return err
	})
	return stored, err
}

// insertReceipts inserts uid's receipts, skipping those already stored.
func insertReceipts(ctx context.Context, tx pgx.Tx, uid string, receipts []Receipt) (int64, error) {
	ids := make([]string, len(receipts))
	at := make([]time.Time, len(receipts))
	delivery := make([]string, len(receipts))
	for i, r := range receipts {
		ids[i], at[i], delivery[i] = r.AlertID, r.ReceivedAt, r.Delivery
	}
	// A batch repeating an alert keeps its first: ON CONFLICT can't touch a
	// row twice in one statement, so duplicates are dropped first.
	tag, err := tx.Exec(ctx, `
		INSERT INTO alert_receipts (user_id, alert_id, received_at, delivery)
		SELECT DISTINCT ON (alert_id) $1, alert_id, received_at, delivery
		FROM unnest($2::text[], $3::timestamptz[], $4::text[]) WITH ORDINALITY AS r (alert_id, received_at, delivery, n)
		ORDER BY alert_id, n
		ON CONFLICT (user_id, alert_id) DO NOTHING`, uid, ids, at, delivery)
	if err != nil {
		return 0, fmt.Errorf("store receipts: %w", err)
	}
	return tag.RowsAffected(), nil
}

// countReceipts records a stored batch in the metrics: of the receipts
// parsed, stored were new, the rest repeats; ignored weren't alerts. A
// batch refused at the hourly cap is counted as capped instead.
func countReceipts(m *metrics, parsed int, stored int64, ignored int) {
	m.alertReceipts.WithLabelValues("stored").Add(float64(stored))
	m.alertReceipts.WithLabelValues("repeat").Add(float64(int64(parsed) - stored))
	m.alertReceipts.WithLabelValues("ignored").Add(float64(ignored))
}
