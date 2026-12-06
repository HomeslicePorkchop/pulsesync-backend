package stacktest

import (
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestHostPort(t *testing.T) {
	const key = "STACKTEST_HOST_PORT"
	inFile := map[string]string{key: "15432"}
	emptyInFile := map[string]string{key: ""}
	for _, tt := range []struct {
		name string
		env  *string // the environment's value; nil if unset
		file map[string]string
		want string
	}{
		{"unset, from the file", nil, inFile, "15432"},
		{"unset, empty in the file", nil, emptyInFile, "5432"},
		{"unset, missing from the file", nil, map[string]string{}, "5432"},
		{"set", ptr("7000"), inFile, "7000"},
		// Compose's `${key:-def}` takes an empty value as unset, and the
		// environment's value wins over the file's.
		{"set but empty", ptr(""), inFile, "5432"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(key, "") // restored after the test
			if tt.env == nil {
				if err := os.Unsetenv(key); err != nil {
					t.Fatal(err)
				}
			} else {
				t.Setenv(key, *tt.env)
			}
			if got := HostPort(tt.file, key, "5432"); got != tt.want {
				t.Errorf("HostPort = %q, want %q", got, tt.want)
			}
		})
	}
}

func ptr(s string) *string { return &s }

// The values compose 5.6 resolves for each line (`docker compose config`).
func TestParseEnv(t *testing.T) {
	for _, tt := range []struct {
		name, in string
		want     map[string]string
	}{
		{"plain", "A=abc\n", map[string]string{"A": "abc"}},
		{"export", "export A=abc\nexport\tB=x\n", map[string]string{"A": "abc", "B": "x"}},
		{"export as part of a name", "exportA=z\nexport=e\n", map[string]string{"exportA": "z", "export": "e"}},
		{"spaces around =", "  A  =  abc  \n\tB=\tx\t\n", map[string]string{"A": "abc", "B": "x"}},
		{"colon", "A: abc\nB:b\n", map[string]string{"A": "abc", "B": "b"}},
		{"= in the value", "A=a=b\n", map[string]string{"A": "a=b"}},
		{"empty", "A=\nB=\"\"\nC=''\n", map[string]string{"A": "", "B": "", "C": ""}},
		{"last wins", "A=1\nA=2\n", map[string]string{"A": "2"}},
		{"comments", "# A=x\n  # B=x\n\nC=1\n", map[string]string{"C": "1"}},
		{"a bare name", "A\nB=1\n", map[string]string{"B": "1"}},
		{"comment after a space", "A=abc # c\nB= #c\n", map[string]string{"A": "abc", "B": "#c"}},
		{"# not after a space", "A=abc#def\nB=#abc\nC=abc\t#c\n", map[string]string{"A": "abc#def", "B": "#abc", "C": "abc\t#c"}},
		{"quotes inside an unquoted value", "A=a\"b\nB=abc\"\n", map[string]string{"A": "a\"b", "B": "abc\""}},
		{"backslash in an unquoted value", `A=a\nb` + "\n", map[string]string{"A": `a\nb`}},
		{"double quotes", "A=\"a b # c\"\nB=\"  abc  \"\nC  =  \"abc\"  \n", map[string]string{"A": "a b # c", "B": "  abc  ", "C": "abc"}},
		{"single quotes", "A='a b # c'\nB='a\"b'\n", map[string]string{"A": "a b # c", "B": "a\"b"}},
		{"after the closing quote", "A=\"abc\" # c\nB=\"a\"b\n", map[string]string{"A": "abc", "B": "a"}},
		{"escapes in double quotes", `A="a\"b\\c\nd\te\rf\$g"` + "\n", map[string]string{"A": "a\"b\\c\nd\te\rf$g"}},
		{"other backslashes in double quotes", `A="a\qb"` + "\n" + `B="a\'b"` + "\n", map[string]string{"A": `a\qb`, "B": `a\'b`}},
		{"no escapes in single quotes", `A='a\nb'` + "\n" + `B='a$b'` + "\n", map[string]string{"A": `a\nb`, "B": "a$b"}},
		{"double quotes over lines", "A=\"l1\n\nl2\\\"x\"\nB=ok\n", map[string]string{"A": "l1\n\nl2\"x", "B": "ok"}},
		{"escaped quote in single quotes", `A='it\'s'` + "\n" + `B='x\\'` + "\n", map[string]string{"A": "it's", "B": `x\\`}},
		{"single quotes over lines", "A='l1\nl2 \\n'\nB=ok\n", map[string]string{"A": "l1\nl2 \\n", "B": "ok"}},
		{"CRLF", "A=abc\r\nB=\"x\"\r\n", map[string]string{"A": "abc", "B": "x"}},
		{"no final newline", "A=abc", map[string]string{"A": "abc"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseEnv(tt.in)
			if err != nil {
				t.Fatal(err)
			}
			if !maps.Equal(got, tt.want) {
				t.Errorf("parseEnv(%q) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}

func TestParseEnvRefuses(t *testing.T) {
	for _, tt := range []struct{ name, in, want string }{
		// Compose refuses these too.
		{"unterminated double quote", "A=1\nB=\"abc\nC=1\n", `line 2: B has an unterminated quoted value`},
		{"unterminated single quote", "A='abc\nB=1\n", `line 1: A has an unterminated quoted value`},
		{"escaped closing single quote", "A='a\\'\nC=ok\n", `line 1: A has an unterminated quoted value`},
		// Compose would expand these.
		{"$ unquoted", "A=a$b\n", "line 1: A has a $"},
		{"$ in double quotes", "A=\"a${B}\"\n", "line 1: A has a $"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := parseEnv(tt.in); err == nil || !strings.HasPrefix(err.Error(), tt.want) {
				t.Errorf("parseEnv(%q) error = %v, want it to start with %q", tt.in, err, tt.want)
			}
		})
	}
}

func TestReadEnvFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")
	if err := os.WriteFile(path, []byte("export POSTGRES_HOST_PORT=\"15432\" # moved\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("POSTGRES_HOST_PORT", "")
	if err := os.Unsetenv("POSTGRES_HOST_PORT"); err != nil {
		t.Fatal(err)
	}
	if got := HostPort(ReadEnvFile(t, path), "POSTGRES_HOST_PORT", "5432"); got != "15432" {
		t.Errorf("HostPort = %q, want 15432", got)
	}
}

func TestPostgresDSN(t *testing.T) {
	t.Setenv("POSTGRES_HOST_PORT", "")
	if err := os.Unsetenv("POSTGRES_HOST_PORT"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("POSTGRES_2_HOST_PORT", "")
	if err := os.Unsetenv("POSTGRES_2_HOST_PORT"); err != nil {
		t.Fatal(err)
	}
	got := PostgresDSN(map[string]string{"POSTGRES_HOST_PORT": "15432"}, "u", "p@ss", "db")
	want := "postgres://u:p%40ss@127.0.0.1:15432,127.0.0.1:5433/db?sslmode=disable&target_session_attrs=read-write&connect_timeout=5"
	if got != want {
		t.Errorf("PostgresDSN = %q, want %q", got, want)
	}
	cfg, err := pgconn.ParseConfig(got)
	if err != nil {
		t.Fatalf("pgx can't parse it: %v", err)
	}
	if cfg.Port != 15432 || len(cfg.Fallbacks) != 1 || cfg.Fallbacks[0].Port != 5433 || cfg.Password != "p@ss" {
		t.Errorf("pgx reads host %s:%d with fallbacks %v", cfg.Host, cfg.Port, cfg.Fallbacks)
	}
}
