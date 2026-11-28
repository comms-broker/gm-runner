package gm

import (
	"bufio"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
)

type recordingTransport struct {
	mu    sync.Mutex
	paths []string
	body  io.ReadCloser
}

func (r *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.paths = append(r.paths, req.URL.Path)
	body := io.NopCloser(strings.NewReader("[]"))
	if strings.HasSuffix(req.URL.Path, receivePath) && r.body != nil {
		body = r.body
	}
	return &http.Response{StatusCode: http.StatusOK, Body: body, Header: http.Header{}, Request: req}, nil
}

func (r *recordingTransport) seen() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.paths...)
}

func ack(t *testing.T, rt http.RoundTripper) error {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://example.invalid/$rpc/x.Messaging/AckMessages", strings.NewReader("[]"))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := rt.RoundTrip(req)
	if resp != nil {
		_ = resp.Body.Close()
	}
	return err
}

func TestGateHoldsAcksWhileAChunkIsBeingHandled(t *testing.T) {
	pr, pw := io.Pipe()
	inner := &recordingTransport{body: pr}
	gate := newAckGate(inner, nil)
	if err := ack(t, gate); err != nil {
		t.Fatalf("an idle gate refused an ack: %v", err)
	}
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://example.invalid/$rpc/x.Messaging/ReceiveMessages", nil)
	resp, err := gate.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(resp.Body)
	go func() {
		_, _ = pw.Write([]byte("[["))
		_, _ = pw.Write([]byte(`[null,["resp-1"]]`))
		_, _ = pw.Write([]byte(`[null,["resp-2"]]`))
		_ = pw.Close()
	}()
	buf := make([]byte, 32*1024)
	if n, err := reader.Read(buf[:2]); n != 2 || err != nil {
		t.Fatalf("opening read = %d, %v", n, err)
	}
	if err := ack(t, gate); !errors.Is(err, errAckDeferred) {
		t.Fatalf("ack while the opening bytes are processed = %v", err)
	}
	if n, err := reader.Read(buf); n == 0 || err != nil {
		t.Fatalf("first chunk = %d, %v", n, err)
	}
	if err := ack(t, gate); !errors.Is(err, errAckDeferred) {
		t.Fatalf("ack while a chunk is processed = %v", err)
	}
	if n, err := reader.Read(buf); n == 0 || err != nil {
		t.Fatalf("second chunk = %d, %v", n, err)
	}
	if err := ack(t, gate); !errors.Is(err, errAckDeferred) {
		t.Fatalf("ack while the second chunk is processed = %v", err)
	}
	if _, err := reader.Read(buf); !errors.Is(err, io.EOF) {
		t.Fatalf("end of stream = %v", err)
	}
	if err := ack(t, gate); err != nil {
		t.Fatalf("ack after the reader came back for more = %v", err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	acks := 0
	for _, p := range inner.seen() {
		if strings.HasSuffix(p, ackPath) {
			acks++
		}
	}
	if acks != 2 {
		t.Fatalf("%d acks reached the server, want 2", acks)
	}
}

func TestGateClosingReleases(t *testing.T) {
	pr, pw := io.Pipe()
	gate := newAckGate(&recordingTransport{body: pr}, nil)
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://example.invalid/ReceiveMessages", nil)
	resp, err := gate.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = pw.Write([]byte("[[")) }()
	if _, err := resp.Body.Read(make([]byte, 8)); err != nil {
		t.Fatal(err)
	}
	if err := ack(t, gate); !errors.Is(err, errAckDeferred) {
		t.Fatalf("ack = %v", err)
	}
	_ = resp.Body.Close()
	_ = resp.Body.Close()
	if err := ack(t, gate); err != nil {
		t.Fatalf("ack after close = %v", err)
	}
}

func TestTaintedGateNeverAcks(t *testing.T) {
	inner := &recordingTransport{}
	gate := newAckGate(inner, nil)
	gate.taint()
	if !gate.isTainted() {
		t.Fatal("taint did not stick")
	}
	if err := ack(t, gate); !errors.Is(err, errAckDeferred) {
		t.Fatalf("ack through a tainted gate = %v", err)
	}
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://example.invalid/web/config", nil)
	resp, err := gate.RoundTrip(req)
	if err != nil {
		t.Fatalf("other requests must pass a tainted gate: %v", err)
	}
	_ = resp.Body.Close()
	if got := inner.seen(); len(got) != 1 || strings.HasSuffix(got[0], ackPath) {
		t.Fatalf("server saw %v", got)
	}
}

type failingTransport struct{}

func (failingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("connection refused")
}

func TestGatePassesErrorsThrough(t *testing.T) {
	gate := newAckGate(failingTransport{}, nil)
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://example.invalid/ReceiveMessages", nil)
	if _, err := gate.RoundTrip(req); err == nil {
		t.Fatal("an inner error was swallowed")
	}
}

func TestClosedPollerRefusesTraffic(t *testing.T) {
	inner := &recordingTransport{}
	p := newPoller(false)
	gate := newAckGate(inner, p)
	p.cli = nil
	p.mu.Lock()
	p.closed = true
	p.phase = pollStarting
	p.mu.Unlock()
	for _, path := range []string{"/web/config", "/$rpc/x.Messaging/SendMessage", ackPath, refreshPath} {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://example.invalid"+path, strings.NewReader("[]"))
		if _, err := gate.RoundTrip(req); !errors.Is(err, errGateClosed) {
			t.Fatalf("%s through a closed gate = %v", path, err)
		}
	}
	if got := inner.seen(); len(got) != 0 {
		t.Fatalf("a closed gate let %v through", got)
	}
}
