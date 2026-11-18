package alerts

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

// hopStore records each alert's hop timestamps (#11), for its timeline to
// be read back with the phone's receipts (make alert-timeline).
type hopStore interface {
	record(ctx context.Context, a *pulsesyncv1.Alert) error
	// markPushed notes that alertID's pushes have gone out.
	markPushed(ctx context.Context, alertID string) error
}

// pgHops writes to the alert_hops table. An alert dispatched again (its
// dedupe mark lost, or the service stopped before marking it) takes the new
// dispatched_at only if the earlier attempt never got as far as pushing, so
// reached no phone; otherwise its phones' receipts are measured from the
// push they got. An attempt stopped part way through its pushes counts as
// pushed, so phones it missed are measured from it too.
type pgHops struct {
	pool *pgxpool.Pool
}

func (p pgHops) record(ctx context.Context, a *pulsesyncv1.Alert) error {
	h := a.GetHops()
	_, err := p.pool.Exec(ctx, `
		INSERT INTO alert_hops (alert_id, sent_at, ingested_at, consumed_at, detected_at, dispatched_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (alert_id) DO UPDATE SET dispatched_at = EXCLUDED.dispatched_at
		WHERE NOT alert_hops.pushed`,
		a.GetAlertId(), hopTime(h.GetSentAt()), hopTime(h.GetIngestedAt()), hopTime(h.GetConsumedAt()),
		hopTime(h.GetDetectedAt()), hopTime(h.GetDispatchedAt()))
	return err
}

func (p pgHops) markPushed(ctx context.Context, alertID string) error {
	_, err := p.pool.Exec(ctx, `UPDATE alert_hops SET pushed = true WHERE alert_id = $1`, alertID)
	return err
}

// hopTime is t, or nil (NULL) if the hop wasn't set.
func hopTime(t *timestamppb.Timestamp) *time.Time {
	if !t.IsValid() {
		return nil
	}
	at := t.AsTime()
	return &at
}
