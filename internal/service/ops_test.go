package service

import (
	"bufio"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestOpsServerSetsEveryTimeout(t *testing.T) {
	srv := OpsServer(":9101", http.NotFoundHandler())
	if srv.Addr != ":9101" || srv.Handler == nil {
		t.Fatalf("OpsServer = %+v, want its address and handler", srv)
	}
	for name, d := range map[string]time.Duration{
		"ReadHeaderTimeout": srv.ReadHeaderTimeout,
		"ReadTimeout":       srv.ReadTimeout,
		"WriteTimeout":      srv.WriteTimeout,
		"IdleTimeout":       srv.IdleTimeout,
	} {
		if d <= 0 {
			t.Errorf("%s = %v, want a limit: the port is published to the VPC (#178)", name, d)
		}
	}
	if srv.MaxHeaderBytes <= 0 || srv.MaxHeaderBytes > 64<<10 {
		t.Errorf("MaxHeaderBytes = %d, want a small limit", srv.MaxHeaderBytes)
	}
}

// A peer that sends half a request and stops is cut off, rather than
// holding the connection for as long as it likes.
func TestOpsServerClosesStalledConnections(t *testing.T) {
	srv := OpsServer("", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.ReadHeaderTimeout = 200 * time.Millisecond // shortened for the test
	ts := httptest.NewUnstartedServer(srv.Handler)
	ts.Config = srv
	ts.Start()
	defer ts.Close()

	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", ts.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := conn.Write([]byte("GET /metrics HTTP/1.1\r\nHost: x\r\n")); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	// The server gives up on the headers and closes: the read ends (EOF, or
	// a 408 first) well before the 5 s deadline.
	start := time.Now()
	_, _ = bufio.NewReader(conn).ReadString(0)
	if waited := time.Since(start); waited >= 4*time.Second {
		t.Errorf("stalled connection still open after %v", waited)
	}
}
