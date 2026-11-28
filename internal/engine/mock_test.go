package engine_test

import (
	"context"
	"errors"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/engine/enginetest"
	"github.com/comms-broker/gm-runner/internal/metrics"
)

const owner = "+15550100010"

var errTransient = errors.New("transient network failure")

type connectCall struct {
	epoch uint64
	ctx   context.Context
	reply chan error
}

type pairCall struct {
	epoch   uint64
	ctx     context.Context
	cookies map[string]string
}

type mockClient struct {
	mu          sync.Mutex
	paired      bool
	numbers     []string
	handler     func(engine.Event) bool
	disconnects int
	wipes       int
	logouts     int
	logoutErrs  []error
	pairs       []pairCall
	pairCode    string
	qrExpiry    time.Time
	pairErr     error
	pairBlock   chan struct{}
	sendFn      func(context.Context, engine.SendRequest) (engine.Sent, error)
	fetchFn     func(context.Context, engine.Media) (io.ReadCloser, error)
	connectHook func(uint64) error
	connects    chan connectCall
}

func newMock(paired bool, numbers ...string) *mockClient {
	return &mockClient{paired: paired, numbers: numbers, connects: make(chan connectCall, 64), pairCode: "payload-1"}
}

func (m *mockClient) Paired() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.paired
}

func (m *mockClient) Numbers() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.numbers)
}

func (m *mockClient) Session() ([]byte, error) {
	if m.Paired() {
		return []byte("session"), nil
	}
	return nil, nil
}

func (m *mockClient) Connect(ctx context.Context, epoch uint64) error {
	m.mu.Lock()
	hook := m.connectHook
	m.mu.Unlock()
	if hook != nil {
		return hook(epoch)
	}
	call := connectCall{epoch: epoch, ctx: ctx, reply: make(chan error, 1)}
	m.connects <- call
	select {
	case err := <-call.reply:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *mockClient) Disconnect() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.disconnects++
}

func (m *mockClient) PairQR(ctx context.Context, epoch uint64) (string, time.Time, error) {
	code, err := m.pair(ctx, epoch, nil)
	m.mu.Lock()
	defer m.mu.Unlock()
	return code, m.qrExpiry, err
}

func (m *mockClient) PairGoogle(ctx context.Context, epoch uint64, cookies map[string]string) (string, error) {
	return m.pair(ctx, epoch, cookies)
}

func (m *mockClient) pair(ctx context.Context, epoch uint64, cookies map[string]string) (string, error) {
	m.mu.Lock()
	m.pairs = append(m.pairs, pairCall{epoch: epoch, ctx: ctx, cookies: cookies})
	block, code, err := m.pairBlock, m.pairCode, m.pairErr
	m.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	return code, err
}

func (m *mockClient) lastPair(t *testing.T) pairCall {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.pairs) == 0 {
		t.Fatal("no pairing call was made")
	}
	return m.pairs[len(m.pairs)-1]
}

func (m *mockClient) Logout(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.logouts++
	if len(m.logoutErrs) > 0 {
		err := m.logoutErrs[0]
		m.logoutErrs = m.logoutErrs[1:]
		return err
	}
	m.paired, m.numbers = false, nil
	return nil
}

func (m *mockClient) Detach() func(context.Context) error {
	m.Wipe()
	return func(context.Context) error {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.logouts++
		if len(m.logoutErrs) > 0 {
			err := m.logoutErrs[0]
			m.logoutErrs = m.logoutErrs[1:]
			return err
		}
		return nil
	}
}

func (m *mockClient) Wipe() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.wipes++
	m.paired, m.numbers = false, nil
}

func (m *mockClient) OnEvent(h func(engine.Event) bool) func() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.handler = h
	return func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.handler = nil
	}
}

func (m *mockClient) emit(ev engine.Event) bool {
	m.mu.Lock()
	h := m.handler
	m.mu.Unlock()
	if h == nil {
		return false
	}
	return h(ev)
}

func (m *mockClient) Send(ctx context.Context, req engine.SendRequest) (engine.Sent, error) {
	m.mu.Lock()
	fn := m.sendFn
	m.mu.Unlock()
	if fn == nil {
		return engine.Sent{ID: req.ID, Chat: req.Chat}, nil
	}
	return fn(ctx, req)
}

func (m *mockClient) FetchMedia(ctx context.Context, media engine.Media) (io.ReadCloser, error) {
	m.mu.Lock()
	fn := m.fetchFn
	m.mu.Unlock()
	if fn == nil {
		return nil, errors.New("no media")
	}
	return fn(ctx, media)
}

func (m *mockClient) setPaired(paired bool, numbers ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.paired, m.numbers = paired, numbers
}

func (m *mockClient) counts() (disconnects, wipes, logouts int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.disconnects, m.wipes, m.logouts
}

func (m *mockClient) nextConnect(t *testing.T) connectCall {
	t.Helper()
	select {
	case c := <-m.connects:
		return c
	case <-time.After(10 * time.Second):
		t.Fatal("no Connect call")
	}
	return connectCall{}
}

func (m *mockClient) noConnect(t *testing.T) {
	t.Helper()
	select {
	case c := <-m.connects:
		t.Fatalf("unexpected Connect call for epoch %d", c.epoch)
	case <-time.After(20 * time.Millisecond):
	}
}

type sinkRecorder struct {
	mu     sync.Mutex
	events []engine.Event
	accept bool
	panics bool
	hook   func(engine.Event)
}

func (s *sinkRecorder) take(ev engine.Event) bool {
	s.mu.Lock()
	hook := s.hook
	s.hook = nil
	s.mu.Unlock()
	if hook != nil {
		hook(ev)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.panics {
		panic("sink blew up")
	}
	s.events = append(s.events, ev)
	return s.accept
}

func (s *sinkRecorder) setAccept(v bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accept = v
}

func (s *sinkRecorder) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.events)
}

type harness struct {
	t      *testing.T
	e      *engine.Engine
	c      *mockClient
	clock  *enginetest.Clock
	notes  *enginetest.Recorder
	sink   *sinkRecorder
	reg    *metrics.Registry
	jitter func(time.Duration) time.Duration
}

func newHarness(t *testing.T, c *mockClient) *harness {
	t.Helper()
	h := &harness{t: t, c: c, clock: enginetest.NewClock(), notes: &enginetest.Recorder{}, sink: &sinkRecorder{accept: true}, reg: metrics.NewRegistry(), jitter: enginetest.MaxJitter}
	e, err := engine.New(engine.Options{
		Client: c, Owner: owner, Notifier: h.notes, Sink: h.sink.take, Metrics: h.reg, Clock: h.clock,
		Jitter: func(d time.Duration) time.Duration { return h.jitter(d) },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h.e = e
	t.Cleanup(e.Stop)
	return h
}

func (h *harness) start(recent int) {
	h.t.Helper()
	if err := h.e.Start(context.Background(), recent); err != nil {
		h.t.Fatalf("Start: %v", err)
	}
}

func (h *harness) wait(state engine.State, reason engine.Reason, paired bool) {
	h.t.Helper()
	enginetest.WaitStatus(h.t, h.e, engine.Status{State: state, Reason: reason, Paired: paired})
}

func (h *harness) connected() connectCall {
	h.t.Helper()
	call := h.c.nextConnect(h.t)
	call.reply <- nil
	h.wait(engine.StateConnected, "", true)
	return call
}

func (h *harness) flush() { h.e.Flush() }
