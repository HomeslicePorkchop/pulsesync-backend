package health

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCheck(t *testing.T) {
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(status)
	}))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")
	_, port, _ := strings.Cut(addr, ":")

	if err := Check(addr); err != nil {
		t.Errorf("Check(%s) = %v, want nil", addr, err)
	}
	if err := Check(":" + port); err != nil {
		t.Errorf("a wildcard address should be probed on loopback: %v", err)
	}
	status = http.StatusServiceUnavailable
	if err := Check(addr); err == nil {
		t.Error("Check() = nil for a 503, want an error")
	}
	if err := Check("no-port"); err == nil {
		t.Error("Check() = nil for an invalid address, want an error")
	}
}
