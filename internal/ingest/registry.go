package ingest

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// registry caches which patient each device is assigned to, so ingest can
// reject frames from unknown devices or naming the wrong patient without a
// database query per request. Kong's API keys identify a fleet, not a device,
// so this catches misconfigured devices and made-up IDs, but not a key holder
// who claims a registered device's ID.
type registry struct {
	load    func(context.Context) (map[string]string, error)
	devices atomic.Pointer[map[string]string]
	// loadedAt is when devices was last loaded, by now. A time.Time, so it
	// keeps the monotonic reading and a wall clock step doesn't change the
	// copy's age.
	loadedAt atomic.Pointer[time.Time]
	// maxAge is how old the copy may get before every frame is rejected
	// (registry_stale; #84): a device removed or reassigned during a database
	// outage mustn't stay accepted for its old patient.
	maxAge time.Duration
	now    func() time.Time
	m      *metrics
	log    *slog.Logger
}

// newRegistry loads the registry once. Ingest can't check any frame without
// it, so a failure here stops the service.
func newRegistry(ctx context.Context, load func(context.Context) (map[string]string, error), maxAge time.Duration, now func() time.Time, m *metrics, log *slog.Logger) (*registry, error) {
	r := &registry{load: load, maxAge: maxAge, now: now, m: m, log: log}
	if err := r.refresh(ctx); err != nil {
		return nil, fmt.Errorf("ingest: load device registry: %w", err)
	}
	return r, nil
}

// patientFor returns the patient assigned to deviceID.
func (r *registry) patientFor(deviceID string) (string, bool) {
	p, ok := (*r.devices.Load())[deviceID]
	return p, ok
}

// fresh reports whether the registry was loaded within maxAge. Until a
// reload succeeds again, no frame can be checked, so none is accepted.
func (r *registry) fresh() bool {
	at := r.loadedAt.Load()
	return at != nil && r.now().Sub(*at) <= r.maxAge
}

// len returns the number of devices with an assigned patient.
func (r *registry) len() int { return len(*r.devices.Load()) }

// run reloads the registry every interval until ctx is cancelled. A failed
// reload keeps the previous copy, so a short database outage doesn't stop
// ingest; one longer than maxAge does (see fresh).
func (r *registry) run(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := r.refresh(ctx); err != nil && ctx.Err() == nil {
				r.m.registryErrors.Inc()
				if r.fresh() {
					r.log.Warn("device registry refresh failed; keeping the previous copy", slog.Any("error", err))
				} else {
					r.log.Error("device registry refresh failed, and the copy is older than INGEST_REGISTRY_MAX_AGE; rejecting every frame",
						slog.Any("error", err), slog.Duration("max_age", r.maxAge))
				}
			}
		}
	}
}

func (r *registry) refresh(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	devices, err := r.load(ctx)
	if err != nil {
		return err
	}
	r.devices.Store(&devices)
	at := r.now()
	r.loadedAt.Store(&at)
	r.m.registryDevices.Set(float64(len(devices)))
	return nil
}

// loadDevices reads every device that has a patient assigned.
func loadDevices(pool *pgxpool.Pool) func(context.Context) (map[string]string, error) {
	return func(ctx context.Context) (map[string]string, error) {
		rows, err := pool.Query(ctx, "SELECT id, patient_id FROM devices WHERE patient_id IS NOT NULL")
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		devices := make(map[string]string)
		for rows.Next() {
			var id, patient string
			if err := rows.Scan(&id, &patient); err != nil {
				return nil, err
			}
			devices[id] = patient
		}
		return devices, rows.Err()
	}
}
