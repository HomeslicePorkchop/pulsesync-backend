// Package stacktest reads the settings of the stack from `make up` for the
// integration tests the way compose does, so they reach the ports it
// publishes with the credentials it uses (#130).
package stacktest

import (
	"cmp"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
)

// HostPort returns the host port compose publishes for the setting key (e.g.
// POSTGRES_HOST_PORT), as `${key:-def}` resolves it: the environment's value
// if key is set there, otherwise env's (from ReadEnvFile); an empty value
// means def, compose's default.
func HostPort(env map[string]string, key, def string) string {
	v, ok := os.LookupEnv(key)
	if !ok {
		v = env[key]
	}
	return cmp.Or(v, def)
}

// RequirePostgresCA skips t unless POSTGRES_TEST_CA_FILE names the CA of
// TimescaleDB's TLS certificates, which PostgresDSN needs: `make
// test-integration` sets it (#167). Without it, a test would fail checking
// the nodes' certificates against the system's CAs.
func RequirePostgresCA(t testing.TB) {
	t.Helper()
	if os.Getenv("POSTGRES_TEST_CA_FILE") == "" {
		t.Skip("POSTGRES_TEST_CA_FILE isn't set: this test needs TimescaleDB's CA from `make up` (infra/pg-tls/ca.pem); run it with make")
	}
}

// PostgresDSN returns the URL the tests reach TimescaleDB's primary at as
// user, on database db (#140): both nodes' host ports (POSTGRES_HOST_PORT and
// POSTGRES_2_HOST_PORT, as HostPort finds them), with
// target_session_attrs=read-write, so pgx connects to whichever node is the
// primary. Over TLS, checking the node's certificate (for 127.0.0.1) against
// the CA in POSTGRES_TEST_CA_FILE, which `make test-integration` sets (#167):
// the nodes refuse connections without TLS. It carries the password: never
// print it.
func PostgresDSN(env map[string]string, user, password, db string) string {
	q := url.Values{
		"sslmode":              {"verify-full"},
		"sslrootcert":          {os.Getenv("POSTGRES_TEST_CA_FILE")},
		"target_session_attrs": {"read-write"},
		"connect_timeout":      {"5"},
	}
	return (&url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(user, password),
		Host:   "127.0.0.1:" + HostPort(env, "POSTGRES_HOST_PORT", "5432") + ",127.0.0.1:" + HostPort(env, "POSTGRES_2_HOST_PORT", "5433"),
		Path:   db,
		// pgx doesn't read "+" as a space, as Encode writes one (in a CA
		// file's path, say), so spaces are written as %20.
		RawQuery: strings.ReplaceAll(q.Encode(), "+", "%20"),
	}).String()
}

// ServicePoolDSN is PostgresDSN for a pgxpool logged in as a service's user,
// capped at 2 connections, so the tests stay within the 6 of a user's
// connections its limit leaves them alongside its service's copies
// (infra/timescaledb/db-init.sh, #170), with several packages' tests
// running at once. Only
// pgxpool reads pool_max_conns; pgx.Connect would send it to the server.
func ServicePoolDSN(env map[string]string, user, password, db string) string {
	return PostgresDSN(env, user, password, db) + "&pool_max_conns=2"
}

// ReadEnvFile reads the settings in the env file at path (infra/.env) as
// compose does: `export`, spaces around `=` (or `:`), single and double
// quotes, quoted values over several lines, and comments after
// " #" in unquoted values. Compose expands `$VAR` in unquoted and
// double-quoted values and these tests don't, so a `$` there fails the test,
// as does an unterminated quote, which compose refuses too.
func ReadEnvFile(t testing.TB, path string) map[string]string {
	t.Helper()
	b, err := os.ReadFile(path) //nolint:gosec // path from the environment
	if err != nil {
		t.Fatal(err)
	}
	env, err := parseEnv(string(b))
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	return env
}

func parseEnv(s string) (map[string]string, error) {
	env := map[string]string{}
	lines := strings.Split(strings.ReplaceAll(s, "\r\n", "\n"), "\n")
	for i := 0; i < len(lines); i++ {
		n := i + 1
		line := strings.TrimLeft(lines[i], " \t")
		if line == "" || line[0] == '#' {
			continue
		}
		if rest, ok := strings.CutPrefix(line, "export"); ok && rest != "" && (rest[0] == ' ' || rest[0] == '\t') {
			line = strings.TrimLeft(rest, " \t")
		}
		sep := strings.IndexAny(line, "=:")
		if sep < 0 {
			continue // a bare name, which compose takes from the environment
		}
		key := strings.TrimRight(line[:sep], " \t")
		v := strings.TrimLeft(line[sep+1:], " \t")
		switch {
		case v != "" && (v[0] == '\'' || v[0] == '"'):
			q, body := v[0], v[1:]
			end := closingQuote(body, q)
			for end < 0 && i+1 < len(lines) {
				i++
				body += "\n" + lines[i]
				end = closingQuote(body, q)
			}
			if end < 0 {
				return nil, fmt.Errorf("line %d: %s has an unterminated quoted value", n, key)
			}
			// Anything after the closing quote, such as a comment, is ignored.
			v = body[:end]
			if q == '"' {
				var err error
				if v, err = unescape(v); err != nil {
					return nil, fmt.Errorf("line %d: %s %w", n, key, err)
				}
			} else {
				// The only escape in single quotes; `\\` stays as it is.
				v = strings.ReplaceAll(v, `\'`, "'")
			}
		default:
			if c := strings.Index(v, " #"); c >= 0 {
				v = v[:c]
			}
			v = strings.TrimRight(v, " \t")
			if strings.Contains(v, "$") {
				return nil, fmt.Errorf("line %d: %s %w", n, key, errDollar)
			}
		}
		env[key] = v
	}
	return env, nil
}

var errDollar = errors.New("has a $, which compose expands and these tests don't; single-quote the value if it's meant literally")

// closingQuote returns the index in s of the quote q that ends a value, or -1.
// Inside either quotes, a backslash escapes the next character.
func closingQuote(s string, q byte) int {
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case q:
			return i
		case '\\':
			i++
		}
	}
	return -1
}

// unescape undoes compose's escapes in a double-quoted value; any other
// backslash is kept.
func unescape(s string) (string, error) {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '$' {
			return "", errDollar
		}
		if c != '\\' || i+1 == len(s) {
			b.WriteByte(c)
			continue
		}
		i++
		switch s[i] {
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case 't':
			b.WriteByte('\t')
		case '\\', '"', '$':
			b.WriteByte(s[i])
		default:
			b.WriteByte('\\')
			b.WriteByte(s[i])
		}
	}
	return b.String(), nil
}
