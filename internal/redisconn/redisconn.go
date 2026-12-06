// Package redisconn holds how the services that keep state in Redis (the
// stream workers and the alert service) connect to it: straight to one
// server, or through Redis Sentinel, which finds the current primary and
// replaces it when it stops (#139). Every connection uses TLS, verified
// against the stack's own CA (REDIS_TLS_CA_FILE), so a client that reaches
// the wrong host never sends it the password.
package redisconn

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
)

// DefaultMasterName is the name the Sentinels in infra/ monitor the primary
// under.
const DefaultMasterName = "pulsesync"

// Config says how a service reaches Redis, read from the environment.
type Config struct {
	// Addr is the Redis server's host:port (REDIS_ADDR), used when
	// SentinelAddrs is empty.
	Addr string
	// Username is the Redis user (REDIS_USERNAME), which the Sentinels
	// have too: pulsesync in infra/. Empty is Redis's default user.
	Username string
	// Password is the user's password (REDIS_PASSWORD), the same on the
	// servers and the Sentinels. It never prints.
	Password config.Secret
	// CAFile is the CA that signed the servers' and Sentinels' certificates
	// (REDIS_TLS_CA_FILE), which is required: never the system's CAs.
	CAFile string
	// SentinelAddrs are the Sentinels' host:port addresses
	// (REDIS_SENTINEL_ADDRS, comma-separated). When set, the client asks
	// them for the current primary instead of using Addr, and follows a
	// failover to the new one.
	SentinelAddrs []string
	// MasterName is the name the Sentinels monitor the primary under
	// (REDIS_SENTINEL_MASTER).
	MasterName string
	// roots holds CAFile's certificates.
	roots *x509.CertPool
}

// LoadConfig reads how to reach Redis. The password and the CA are
// required.
func LoadConfig() (Config, error) {
	cfg := Config{
		Addr:       env("REDIS_ADDR", "redis:6379"),
		Username:   strings.TrimSpace(os.Getenv("REDIS_USERNAME")),
		Password:   config.Secret(os.Getenv("REDIS_PASSWORD")),
		CAFile:     strings.TrimSpace(os.Getenv("REDIS_TLS_CA_FILE")),
		MasterName: env("REDIS_SENTINEL_MASTER", DefaultMasterName),
	}
	if len(cfg.Password) == 0 {
		return Config{}, errors.New("REDIS_PASSWORD is required")
	}
	if cfg.CAFile == "" {
		return Config{}, errors.New("REDIS_TLS_CA_FILE is required (the CA that signed the Redis servers' and Sentinels' certificates)")
	}
	roots, err := LoadCA(cfg.CAFile)
	if err != nil {
		return Config{}, fmt.Errorf("REDIS_TLS_CA_FILE: %w", err)
	}
	cfg.roots = roots
	if v := strings.TrimSpace(os.Getenv("REDIS_SENTINEL_ADDRS")); v != "" {
		for a := range strings.SplitSeq(v, ",") {
			a = strings.TrimSpace(a)
			if host, port, err := net.SplitHostPort(a); err != nil || host == "" || port == "" {
				return Config{}, fmt.Errorf("REDIS_SENTINEL_ADDRS must be comma-separated host:port addresses such as redis-sentinel-1:26379, got %q", v)
			}
			cfg.SentinelAddrs = append(cfg.SentinelAddrs, a)
		}
	}
	return cfg, nil
}

// Replicated reports whether Redis is reached through Sentinel, so a replica
// is expected to hold a copy of every write.
func (c Config) Replicated() bool { return len(c.SentinelAddrs) > 0 }

// LoadCA reads the PEM certificates in file.
func LoadCA(file string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(file) //nolint:gosec // path from the environment
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%s has no PEM certificates", file)
	}
	return roots, nil
}

// TLSConfig returns the TLS settings for connections verified against
// roots. ServerName is left empty: go-redis's dialers set it to the host of
// each address dialled, Sentinel or server, so every certificate is checked
// against the name it was reached by.
func TLSConfig(roots *x509.CertPool) *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}
}

// NewClient returns a client for the current primary with at most poolSize
// connections. Through Sentinel, the client asks the Sentinels for the
// primary, and on a failover (Sentinel's +switch-master, or the first
// READONLY reply from the old one) closes its pooled connections and
// reconnects to the new one. go-redis means to close only those not to the
// new primary, but compares each connection's IP with the hostname the
// Sentinels announce, so it closes them all (go-redis v9.24 sentinel.go,
// onFailover). Commands meanwhile fail, and are retried by the caller as
// any Redis error is. Every call is bounded by its context.
func (c Config) NewClient(poolSize int) *redis.Client {
	if c.Replicated() {
		return redis.NewFailoverClient(&redis.FailoverOptions{
			MasterName:            c.MasterName,
			SentinelAddrs:         c.SentinelAddrs,
			SentinelUsername:      c.Username,
			SentinelPassword:      string(c.Password),
			Username:              c.Username,
			Password:              string(c.Password),
			TLSConfig:             TLSConfig(c.roots),
			ContextTimeoutEnabled: true,
			PoolSize:              poolSize,
			// Skip CLIENT SETINFO. The failover client never uses the
			// maintenance notifications handshake.
			DisableIdentity: true,
		})
	}
	return redis.NewClient(&redis.Options{
		Addr:                  c.Addr,
		Username:              c.Username,
		Password:              string(c.Password),
		TLSConfig:             TLSConfig(c.roots),
		ContextTimeoutEnabled: true,
		PoolSize:              poolSize,
		// Skip CLIENT SETINFO and the maintenance notifications handshake,
		// which only Redis Enterprise and Cloud use.
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
}

func env(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}
