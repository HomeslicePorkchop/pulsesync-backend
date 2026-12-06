// Package redisconntest finds the stack's current Redis primary for
// integration tests. Either of the two Redis servers may be the primary
// after a failover (#139), and the Sentinels name it by its compose
// hostname, which doesn't resolve from the host, so tests are given both
// servers' published addresses and ask each one its role.
//
// The tests connect as the services do: over TLS, verified against the CA
// in REDIS_TEST_CA_FILE (which `make test-integration` sets), as the
// pulsesync user.
package redisconntest

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/redisconn"
)

// Username is the Redis user the services and tests log in as.
const Username = "pulsesync"

// Primary returns a client for whichever of addrs (comma-separated
// host:port, as WORKERS_TEST_REDIS_ADDR is) is the primary now, closed when
// t ends. It fails t if none is.
func Primary(t testing.TB, addrs, password string) *redis.Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rdb, err := Dial(ctx, addrs, password)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

// Dial returns a client for whichever of addrs is the primary now, which
// the caller closes.
//
// A server restarted after a failover says it's a primary for the few
// seconds until a Sentinel makes it a replica of the new one, so if more
// than one server says it's the primary, the one with the most replicas
// attached wins, and if that's a tie, Dial asks again until ctx is done.
func Dial(ctx context.Context, addrs, password string) (*redis.Client, error) {
	caFile := os.Getenv("REDIS_TEST_CA_FILE")
	if caFile == "" {
		return nil, errors.New("REDIS_TEST_CA_FILE isn't set; run `make test-integration`")
	}
	roots, err := redisconn.LoadCA(caFile)
	if err != nil {
		return nil, fmt.Errorf("REDIS_TEST_CA_FILE: %w", err)
	}
	for {
		rdb, err := dialPrimary(ctx, addrs, password, roots)
		if !errors.Is(err, errTie) {
			return rdb, err
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("%w: %w", err, ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

var (
	errTie       = errors.New("more than one Redis server says it's the primary, with the same number of replicas")
	errNoPrimary = errors.New("no Redis server says it's the primary")
)

// dialPrimary asks each of addrs its role once and returns a client for the
// primary. It returns errTie if the primary can't be told yet.
func dialPrimary(ctx context.Context, addrs, password string, roots *x509.CertPool) (*redis.Client, error) {
	var (
		clients []*redis.Client
		infos   []string
		errs    []error
	)
	for addr := range strings.SplitSeq(addrs, ",") {
		addr = strings.TrimSpace(addr)
		if addr == "" {
			continue
		}
		rdb := redis.NewClient(&redis.Options{
			Addr: addr, Username: Username, Password: password,
			TLSConfig: redisconn.TLSConfig(roots),
		})
		// ROLE is an admin command, which the pulsesync user can't run.
		info, err := rdb.Info(ctx, "replication").Result()
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", addr, err))
			_ = rdb.Close()
			continue
		}
		clients, infos = append(clients, rdb), append(infos, info)
	}
	i, err := pickPrimary(infos)
	for j, rdb := range clients {
		if j != i {
			_ = rdb.Close()
		}
	}
	switch {
	case errors.Is(err, errNoPrimary):
		return nil, fmt.Errorf("%w among %q: %w", err, addrs, errors.Join(errs...))
	case err != nil:
		return nil, err
	}
	return clients[i], nil
}

// pickPrimary returns the index of the primary among the servers' INFO
// replication outputs: the one that says it's a primary with the most
// replicas attached. It returns errTie if two such have the same count, and
// errNoPrimary if none says it's a primary.
func pickPrimary(infos []string) (int, error) {
	best, bestReps, tie := -1, -1, false
	for i, info := range infos {
		role, replicas := parseReplication(info)
		switch {
		case role != "master" || replicas < bestReps:
		case replicas == bestReps:
			tie = true
		default:
			best, bestReps, tie = i, replicas, false
		}
	}
	switch {
	case best < 0:
		return -1, errNoPrimary
	case tie:
		return -1, errTie
	}
	return best, nil
}

// parseReplication returns the role and connected_slaves from INFO
// replication's output.
func parseReplication(info string) (role string, replicas int) {
	for line := range strings.Lines(info) {
		k, v, _ := strings.Cut(strings.TrimSpace(line), ":")
		switch k {
		case "role":
			role = v
		case "connected_slaves":
			replicas, _ = strconv.Atoi(v)
		}
	}
	return role, replicas
}

// CAFile writes a self-signed CA certificate to a file in t's temporary
// directory and returns its path, for tests of config loading that require
// REDIS_TLS_CA_FILE.
func CAFile(t testing.TB) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
