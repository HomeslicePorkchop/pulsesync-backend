package redisconntest

import (
	"errors"
	"testing"
)

func TestPickPrimary(t *testing.T) {
	primary := func(replicas string) string {
		return "# Replication\r\nrole:master\r\nconnected_slaves:" + replicas + "\r\n"
	}
	replica := "# Replication\r\nrole:slave\r\nmaster_host:redis-a\r\n"
	for _, tc := range []struct {
		name  string
		infos []string
		want  int
		err   error
	}{
		{"one primary", []string{primary("1")}, 0, nil},
		{"primary and replica", []string{replica, primary("1")}, 1, nil},
		{"restarted old primary", []string{primary("0"), primary("1")}, 1, nil},
		{"more replicas first", []string{primary("1"), primary("0")}, 0, nil},
		{"tie", []string{primary("0"), primary("0")}, -1, errTie},
		{"tie with replicas", []string{primary("1"), primary("1")}, -1, errTie},
		{"tie then more", []string{primary("0"), primary("0"), primary("1")}, 2, nil},
		{"more then tie below", []string{primary("2"), primary("1"), primary("1")}, 0, nil},
		{"no primary", []string{replica, replica}, -1, errNoPrimary},
		{"no servers", nil, -1, errNoPrimary},
	} {
		got, err := pickPrimary(tc.infos)
		if got != tc.want || !errors.Is(err, tc.err) {
			t.Errorf("%s: pickPrimary() = %d, %v; want %d, %v", tc.name, got, err, tc.want, tc.err)
		}
	}
}
