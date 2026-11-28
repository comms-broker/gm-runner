package rpc_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"

	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/logx"
	"github.com/comms-broker/gm-runner/internal/metrics"
	"github.com/comms-broker/gm-runner/internal/rpc"
	"github.com/comms-broker/gm-runner/internal/safego"
)

const (
	testToken  = "runner-token-0123456789"
	testNumber = "15550100001"
)

var panicLog syncBuffer

func TestMain(m *testing.M) {
	safego.Install(logx.New(&panicLog, slog.LevelDebug), metrics.NewRegistry())
	goleak.VerifyTestMain(m)
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type fakeEngine struct {
	mu         sync.Mutex
	status     rpc.StatusView
	pending    int
	pairQR     func(ctx context.Context) (string, error)
	pairGoogle func(ctx context.Context, cookies map[string]string) (string, error)
	cancels    int
	connect    func() error
	reconnect  func() error
	logout     func(ctx context.Context) error
	send       func(ctx context.Context, req engine.SendRequest) (engine.Sent, error)
	fetch      func(ctx context.Context, m engine.Media, l engine.MediaLimits) (io.ReadCloser, error)
	sends      []engine.SendRequest
	limits     []engine.MediaLimits
	statusHook func()
}

func (f *fakeEngine) Status() rpc.StatusView {
	f.mu.Lock()
	hook := f.statusHook
	st := f.status
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return st
}

func (f *fakeEngine) setStatus(st rpc.StatusView) {
	f.mu.Lock()
	f.status = st
	f.mu.Unlock()
}

func (f *fakeEngine) Pending() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pending
}

func (f *fakeEngine) PairQR(ctx context.Context) (string, error) {
	f.mu.Lock()
	fn := f.pairQR
	f.mu.Unlock()
	if fn == nil {
		return "", engine.ErrPairFailed
	}
	return fn(ctx)
}

func (f *fakeEngine) PairGoogle(ctx context.Context, cookies map[string]string) (string, error) {
	f.mu.Lock()
	fn := f.pairGoogle
	f.mu.Unlock()
	if fn == nil {
		return "", engine.ErrPairFailed
	}
	return fn(ctx, cookies)
}

func (f *fakeEngine) CancelPair() {
	f.mu.Lock()
	f.cancels++
	f.mu.Unlock()
}

func (f *fakeEngine) cancelCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cancels
}

func call(fn func() error) error {
	if fn == nil {
		return nil
	}
	return fn()
}

func (f *fakeEngine) Connect() error {
	f.mu.Lock()
	fn := f.connect
	f.mu.Unlock()
	return call(fn)
}

func (f *fakeEngine) Reconnect() error {
	f.mu.Lock()
	fn := f.reconnect
	f.mu.Unlock()
	return call(fn)
}

func (f *fakeEngine) Logout(ctx context.Context) error {
	f.mu.Lock()
	fn := f.logout
	f.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(ctx)
}

func (f *fakeEngine) Send(ctx context.Context, req engine.SendRequest) (engine.Sent, error) {
	f.mu.Lock()
	f.sends = append(f.sends, req)
	fn := f.send
	f.mu.Unlock()
	if fn == nil {
		return engine.Sent{ID: req.ID, Chat: req.Chat, Timestamp: time.Unix(1700000000, 0)}, nil
	}
	return fn(ctx, req)
}

func (f *fakeEngine) FetchMedia(ctx context.Context, m engine.Media, l engine.MediaLimits) (io.ReadCloser, error) {
	f.mu.Lock()
	f.limits = append(f.limits, l)
	fn := f.fetch
	f.mu.Unlock()
	return fn(ctx, m, l)
}

type harness struct {
	t       *testing.T
	eng     *fakeEngine
	pairing *rpc.Pairing
	client  runnerv1.RunnerServiceClient
	conn    *grpc.ClientConn
	server  *rpc.Server
	logs    *syncBuffer
	reg     *metrics.Registry
}

func newHarness(t *testing.T, mutate func(*rpc.Options)) *harness {
	t.Helper()
	h := &harness{t: t, eng: &fakeEngine{status: rpc.StatusView{State: engine.StateUnpaired}}, pairing: rpc.NewPairing(), logs: &syncBuffer{}, reg: metrics.NewRegistry()}
	opts := rpc.Options{
		Engine:         h.eng,
		Pairing:        h.pairing,
		Token:          testToken,
		ExpectedNumber: testNumber,
		Version:        rpc.VersionInfo{Version: "v1.2.3", Commit: "abc123", Engine: "fake", ProtocolVersion: "v0.2611.0"},
		Metrics:        rpc.NewMetrics(h.reg),
		Logger:         logx.New(h.logs, slog.LevelDebug),
		Now:            func() time.Time { return time.Unix(1700000000, 0) },
	}
	if mutate != nil {
		mutate(&opts)
	}
	srv, err := rpc.New(opts)
	if err != nil {
		t.Fatalf("rpc.New: %v", err)
	}
	h.server = srv
	lis := bufconn.Listen(1 << 20)
	served := make(chan error, 1)
	go func() { served <- srv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	h.conn = conn
	h.client = runnerv1.NewRunnerServiceClient(conn)
	t.Cleanup(func() {
		_ = conn.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(ctx)
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	return h
}

func authed(ctx context.Context) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+testToken)
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return authed(ctx)
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
