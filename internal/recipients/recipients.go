// Package recipients looks up who receives a patient's alerts: the FCM
// tokens of staff who follow the patient or their ward (#9). The API writes
// the tokens and follows; the alert service (#10) reads them here.
package recipients

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// StaleAfter is how long a token is used without being registered again.
// The apps register their token each time they start, so an older one is
// most likely from an uninstalled app or a phone that's been put away.
const StaleAfter = 60 * 24 * time.Hour

// Recipient is one FCM registration token, its platform (ANDROID, IOS or
// WEB), and the Firebase UID of the staff member it belongs to: the app drops
// a push meant for anyone but the user signed in.
type Recipient struct {
	Token    string
	Platform string
	UserID   string
}

// Registry reads and prunes the FCM token registry. Its cutoffs use the
// database's clock, which wrote last_seen_at, not this host's: a host clock
// running fast must not make every token stale, least of all for Purge,
// which can't be undone (#42).
type Registry struct {
	pool *pgxpool.Pool
}

// New returns a Registry using pool.
func New(pool *pgxpool.Pool) *Registry {
	return &Registry{pool: pool}
}

// ForPatient returns the tokens to send patientID's alerts to: those of
// every staff member following the patient, or the ward the patient is in
// now, registered within StaleAfter. Each token appears once, however many
// ways its user follows the patient. An unknown patient has none.
func (r *Registry) ForPatient(ctx context.Context, patientID string) ([]Recipient, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT DISTINCT t.token, t.platform, t.user_id
		FROM fcm_tokens t
		JOIN follows f ON f.user_id = t.user_id
		WHERE (f.patient_id = $1 OR f.ward = (SELECT ward FROM patients WHERE id = $1))
			AND t.last_seen_at > now() - make_interval(secs => $2)
		ORDER BY t.token`, patientID, StaleAfter.Seconds())
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Recipient, error) {
		var rc Recipient
		return rc, row.Scan(&rc.Token, &rc.Platform, &rc.UserID)
	})
}

// Remove deletes tokens FCM reported as no longer valid, so they aren't
// tried again. It returns how many were deleted; tokens already gone are
// ignored. Remove a token on UNREGISTERED, but on INVALID_ARGUMENT only if
// the error names the token: INVALID_ARGUMENT also means a bad message, and
// a bug in the payload would otherwise delete every recipient's token.
func (r *Registry) Remove(ctx context.Context, tokens ...string) (int64, error) {
	if len(tokens) == 0 {
		return 0, nil
	}
	tag, err := r.pool.Exec(ctx, `DELETE FROM fcm_tokens WHERE token = ANY($1)`, tokens)
	return tag.RowsAffected(), err
}

// Purge deletes the tokens ForPatient no longer uses: those not registered
// within StaleAfter. They're personal data with no other use (#42). It
// returns how many were deleted. Its cutoff is ForPatient's, so at any one
// time the two are exact complements: a token is either used or purged.
func (r *Registry) Purge(ctx context.Context) (int64, error) {
	tag, err := r.pool.Exec(ctx, `DELETE FROM fcm_tokens WHERE last_seen_at <= now() - make_interval(secs => $1)`, StaleAfter.Seconds())
	return tag.RowsAffected(), err
}
