package api

import (
	"context"
	"fmt"
	"io"
	"regexp"
	"time"
)

// maxReceipts bounds one POST /v1/me/alert-receipts; the app sends at most
// this many at a time.
const maxReceipts = 100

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
// for good; so a receipt for something that can't be an alert isn't one,
// and is left out instead (ignored reports how many were). Its errors never
// depend on whether an alert exists.
func parseReceipts(r io.Reader) (receipts []Receipt, ignored int, err error) {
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
		if !alertIDPattern.MatchString(*rc.AlertID) {
			ignored++
			continue
		}
		receipts = append(receipts, Receipt{AlertID: *rc.AlertID, ReceivedAt: at.UTC(), Delivery: *rc.Delivery})
	}
	return receipts, ignored, nil
}

// storeReceipts records uid's receipts, keeping the first received_at per
// alert: a repeat is ignored. It returns how many were new.
func (s *store) storeReceipts(ctx context.Context, uid string, receipts []Receipt) (int64, error) {
	if len(receipts) == 0 {
		return 0, nil
	}
	ids := make([]string, len(receipts))
	at := make([]time.Time, len(receipts))
	delivery := make([]string, len(receipts))
	for i, r := range receipts {
		ids[i], at[i], delivery[i] = r.AlertID, r.ReceivedAt, r.Delivery
	}
	// A batch repeating an alert keeps its first: ON CONFLICT can't touch a
	// row twice in one statement, so duplicates are dropped first.
	tag, err := s.pool.Exec(ctx, `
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
