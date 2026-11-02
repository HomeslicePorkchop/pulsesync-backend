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
	m       *metrics
	log     *slog.Logger
}

// newRegistry loads the registry once. Ingest can't check any frame without
// it, so a failure here stops the service.
func newRegistry(ctx context.Context, load func(context.Context) (map[string]string, error), m *metrics, log *slog.Logger) (*registry, error) {
	r := &registry{load: load, m: m, log: log}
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

// len returns the number of devices with an assigned patient.
func (r *registry) len() int { return len(*r.devices.Load()) }

// run reloads the registry every interval until ctx is cancelled. A failed
// reload keeps the previous copy, so a database outage doesn't stop ingest.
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
				r.log.Warn("device registry refresh failed; keeping the previous copy", slog.Any("error", err))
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
