// Package kafkaauth holds how every PulseSync service connects to Kafka: SASL
// (SCRAM-SHA-512) with the service's own user, over TLS (#79). The broker's
// ACLs decide what each user may do (infra/kafka/init.sh).
package kafkaauth

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
)

// Config holds a service's Kafka credentials, read from the environment.
type Config struct {
	// Username is the service's SCRAM user (KAFKA_SASL_USERNAME).
	Username string
	// Password is its password (KAFKA_SASL_PASSWORD). It never prints.
	Password config.Secret
	// CAFile is a PEM file of the CAs trusted to sign the brokers'
	// certificates (KAFKA_TLS_CA_FILE). Empty means the system's.
	CAFile string
}

// LoadConfig reads the Kafka credentials. A username and password are
// required: no broker of the stack accepts a client without them.
func LoadConfig() (Config, error) {
	cfg := Config{
		Username: strings.TrimSpace(os.Getenv("KAFKA_SASL_USERNAME")),
		Password: config.Secret(os.Getenv("KAFKA_SASL_PASSWORD")),
		CAFile:   strings.TrimSpace(os.Getenv("KAFKA_TLS_CA_FILE")),
	}
	if cfg.Username == "" || len(cfg.Password) == 0 {
		return Config{}, errors.New("kafka: KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD are required")
	}
	return cfg, nil
}

// Opts returns the client options that connect with these credentials over
// TLS, verifying each broker's certificate against the broker's address. The
// slice has no spare capacity, so appending to it never changes it.
func (c Config) Opts() ([]kgo.Opt, error) {
	tc := &tls.Config{MinVersion: tls.VersionTLS12}
	if c.CAFile != "" {
		pem, err := os.ReadFile(c.CAFile)
		if err != nil {
			return nil, fmt.Errorf("kafka: read KAFKA_TLS_CA_FILE: %w", err)
		}
		tc.RootCAs = x509.NewCertPool()
		if !tc.RootCAs.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("kafka: KAFKA_TLS_CA_FILE %s has no PEM certificates", c.CAFile)
		}
	}
	auth := scram.Auth{User: c.Username, Pass: string(c.Password)}
	return []kgo.Opt{
		// franz-go sets the ServerName to each broker's host.
		kgo.DialTLSConfig(tc),
		kgo.SASL(auth.AsSha512Mechanism()),
	}, nil
}
