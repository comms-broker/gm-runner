package httpd_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/httpd"
	"github.com/comms-broker/gm-runner/internal/metrics"
	"github.com/comms-broker/gm-runner/internal/rpc"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func version() *runnerv1.VersionResponse {
	return rpc.VersionInfo{Version: "v1.2.3", Commit: "abc123", Engine: "fake", ProtocolVersion: "v0.2611.0"}.Response()
}

func registry() *metrics.Registry {
	reg := metrics.NewRegistry()
	reg.Counter("commsbroker_runner_test_total", "A test counter.").Add(3)
	return reg
}

func handler(t *testing.T, w httpd.MetricsWriter) http.Handler {
	t.Helper()
	h, err := httpd.NewHandler(httpd.Options{Metrics: w, Version: version()})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func do(h http.Handler, method, target string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, target, nil))
	return rec
}

func TestNewHandlerValidates(t *testing.T) {
	for name, o := range map[string]httpd.Options{
		"no metrics":    {Version: version()},
		"no version":    {Metrics: registry()},
		"no source url": {Metrics: registry(), Version: &runnerv1.VersionResponse{Version: "v1"}},
	} {
		if _, err := httpd.NewHandler(o); err == nil {
			t.Errorf("%s: accepted", name)
		}
		if _, err := httpd.New(o); err == nil {
			t.Errorf("%s: New accepted", name)
		}
	}
}

func TestRoutes(t *testing.T) {
	h := handler(t, registry())
	rec := do(h, http.MethodGet, "/healthz")
	if rec.Code != http.StatusOK || rec.Body.String() != "{\"status\":\"ok\"}\n" || rec.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("healthz = %d %q", rec.Code, rec.Body.String())
	}
	rec = do(h, http.MethodGet, "/metrics")
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != metrics.ContentType || !strings.Contains(rec.Body.String(), "commsbroker_runner_test_total 3") {
		t.Fatalf("metrics = %d %q", rec.Code, rec.Body.String())
	}
	rec = do(h, http.MethodGet, "/version")
	var got runnerv1.VersionResponse
	if err := protojson.Unmarshal(rec.Body.Bytes(), &got); err != nil || !proto.Equal(&got, version()) {
		t.Fatalf("version = %q, %v", rec.Body.String(), err)
	}
	if !strings.Contains(rec.Body.String(), `"source_url":"https://github.com/comms-broker/gm-runner"`) || !strings.Contains(rec.Body.String(), `"protocol_version"`) {
		t.Fatalf("version does not use proto field names: %s", rec.Body.String())
	}
	rec = do(h, http.MethodGet, "/source")
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != rpc.SourceURL {
		t.Fatalf("source = %d %q", rec.Code, rec.Header().Get("Location"))
	}
	for _, path := range []string{"/healthz", "/metrics", "/version", "/source"} {
		rec := do(h, http.MethodHead, path)
		if rec.Code != http.StatusOK && rec.Code != http.StatusFound {
			t.Fatalf("HEAD %s = %d", path, rec.Code)
		}
		if rec.Header().Get("X-Content-Type-Options") != "nosniff" || rec.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("HEAD %s headers = %v", path, rec.Header())
		}
	}
}

func TestNothingElseIsRouted(t *testing.T) {
	h := handler(t, registry())
	for _, path := range []string{"/", "/healthz/", "/HEALTHZ", "/metrics/x", "/debug/pprof/", "/debug/pprof/heap", "/version.json", "/sourcecode"} {
		if rec := do(h, http.MethodGet, path); rec.Code != http.StatusNotFound {
			t.Errorf("GET %s = %d", path, rec.Code)
		}
	}
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch, http.MethodOptions, "TRACE"} {
		rec := do(h, method, "/healthz")
		if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != "GET, HEAD" {
			t.Errorf("%s /healthz = %d allow %q", method, rec.Code, rec.Header().Get("Allow"))
		}
	}
}

type brokenMetrics struct{}

func (brokenMetrics) WriteText(io.Writer) error { return errors.New("broken") }

func TestMetricsFailure(t *testing.T) {
	if rec := do(handler(t, brokenMetrics{}), http.MethodGet, "/metrics"); rec.Code != http.StatusInternalServerError || strings.Contains(rec.Body.String(), "broken") {
		t.Fatalf("metrics = %d %q", rec.Code, rec.Body.String())
	}
}

func serve(t *testing.T, o httpd.Options) string {
	t.Helper()
	o.Metrics, o.Version = registry(), version()
	srv, err := httpd.New(o)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(l) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
		if err := <-done; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	return l.Addr().String()
}

func TestServerOverTCP(t *testing.T) {
	addr := serve(t, httpd.Options{})
	client := &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	t.Cleanup(client.CloseIdleConnections)
	for path, code := range map[string]int{"/healthz": 200, "/metrics": 200, "/version": 200, "/source": 302, "/nope": 404} {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+addr+path, nil)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != code {
			t.Errorf("GET %s = %d, want %d", path, resp.StatusCode, code)
		}
	}
}

func TestHeaderLimit(t *testing.T) {
	addr := serve(t, httpd.Options{})
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	_, _ = io.WriteString(conn, "GET /healthz HTTP/1.1\r\nHost: x\r\nX-Big: "+strings.Repeat("a", 32<<10)+"\r\n\r\n")
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}

func TestSlowHeadersAreCut(t *testing.T) {
	addr := serve(t, httpd.Options{ReadHeaderTimeout: 100 * time.Millisecond, ReadTimeout: 100 * time.Millisecond})
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = io.WriteString(conn, "GET /healthz HTTP/1.1\r\nHost: x\r\n")
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	start := time.Now()
	_, err = io.ReadAll(conn)
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		t.Fatal("the server kept the slow connection open")
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("the server waited for the slow client")
	}
}

func TestIdleConnectionsAreClosed(t *testing.T) {
	addr := serve(t, httpd.Options{IdleTimeout: 100 * time.Millisecond})
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = io.WriteString(conn, "GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n")
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if _, err := br.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("the idle connection stayed open: %v", err)
	}
}
