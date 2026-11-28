package app

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine/enginetest"
	"github.com/comms-broker/gm-runner/internal/logx"
	"github.com/comms-broker/gm-runner/internal/store"
)

type scriptedLeaser struct {
	mu       sync.Mutex
	answers  []error
	calls    int
	block    chan struct{}
	released []string
	idle     []int
}

func (s *scriptedLeaser) Lease(ctx context.Context, instance string) (int64, error) {
	s.mu.Lock()
	s.calls++
	var err error
	if len(s.answers) > 0 {
		err, s.answers = s.answers[0], s.answers[1:]
	}
	block := s.block
	s.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	if err != nil {
		return 0, err
	}
	return 7, nil
}

func (s *scriptedLeaser) Release(_ context.Context, instance string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.released = append(s.released, instance)
	return nil
}

func (s *scriptedLeaser) Disconnect() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.idle = append(s.idle, s.calls)
}

func (s *scriptedLeaser) disconnects() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.idle)
}

func (s *scriptedLeaser) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (s *scriptedLeaser) setBlock(ch chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.block = ch
}

func newTestLease(s *scriptedLeaser) (*lease, *enginetest.Clock) {
	clock := enginetest.NewClock()
	return &lease{store: s, instance: "0123456789abcdef0123456789abcdef", clock: clock, log: logx.Discard()}, clock
}

var errTransientLease = errors.Join(store.ErrRetryable, errors.New("connection reset"))

func runAsync(fn func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- fn() }()
	return done
}

func wait(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("timed out")
		return nil
	}
}

func TestInstanceIDIs32Hex(t *testing.T) {
	a, err := newInstanceID()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := newInstanceID()
	if len(a) != 32 || a == b || !instanceHex(a) {
		t.Fatalf("instance ids %q %q", a, b)
	}
}

func instanceHex(s string) bool {
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func TestAcquireWaitsWhileTheLeaseIsHeld(t *testing.T) {
	s := &scriptedLeaser{answers: []error{store.ErrLeaseHeld, store.ErrLeaseHeld, errTransientLease}}
	l, clock := newTestLease(s)
	done := runAsync(func() error { return l.acquire(context.Background()) })
	for want := 1; want <= 3; want++ {
		clock.WaitTimer(t, LeaseEvery)
		if got := s.callCount(); got != want {
			t.Fatalf("calls = %d, want %d", got, want)
		}
		clock.Advance(LeaseEvery)
	}
	if err := wait(t, done); err != nil {
		t.Fatal(err)
	}
	if s.callCount() != 4 || l.epoch != 7 || !l.lastOK.Equal(clock.Now()) {
		t.Fatalf("calls %d epoch %d lastOK %v", s.callCount(), l.epoch, l.lastOK)
	}
	if got := s.disconnects(); !slices.Equal(got, []int{0, 1, 2, 3}) {
		t.Fatalf("disconnected after calls %v, want before the first and after every refused one", got)
	}
}

func TestAcquireFailsOnAPermanentError(t *testing.T) {
	s := &scriptedLeaser{answers: []error{errors.New("permission denied")}}
	l, _ := newTestLease(s)
	if err := l.acquire(context.Background()); err == nil || errors.Is(err, ErrLeaseLost) {
		t.Fatalf("acquire = %v", err)
	}
}

func TestAcquireStopsWithTheContext(t *testing.T) {
	s := &scriptedLeaser{answers: []error{store.ErrLeaseHeld}}
	l, clock := newTestLease(s)
	ctx, cancel := context.WithCancel(context.Background())
	done := runAsync(func() error { return l.acquire(ctx) })
	clock.WaitTimer(t, LeaseEvery)
	cancel()
	if err := wait(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("acquire = %v", err)
	}
}

func TestKeepRenewsEveryTenSeconds(t *testing.T) {
	s := &scriptedLeaser{}
	l, clock := newTestLease(s)
	l.lastOK = clock.Now()
	ctx, cancel := context.WithCancel(context.Background())
	done := runAsync(func() error { return l.keep(ctx) })
	for want := 1; want <= 5; want++ {
		clock.WaitTimer(t, LeaseEvery)
		clock.Advance(LeaseEvery)
		enginetest.Eventually(t, func() bool { return s.callCount() == want }, "renewal %d", want)
	}
	clock.WaitTimer(t, LeaseEvery)
	if !l.lastOK.Equal(clock.Now()) {
		t.Fatalf("lastOK = %v, now %v", l.lastOK, clock.Now())
	}
	cancel()
	if err := wait(t, done); err != nil {
		t.Fatalf("keep = %v", err)
	}
}

func TestKeepReportsALeaseHeldByAnotherInstance(t *testing.T) {
	s := &scriptedLeaser{answers: []error{nil, store.ErrLeaseHeld}}
	l, clock := newTestLease(s)
	l.lastOK = clock.Now()
	done := runAsync(func() error { return l.keep(context.Background()) })
	for range 2 {
		clock.WaitTimer(t, LeaseEvery)
		clock.Advance(LeaseEvery)
	}
	if err := wait(t, done); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("keep = %v", err)
	}
}

func TestKeepGivesUpThirtySecondsAfterTheLastSuccessfulCallWasSent(t *testing.T) {
	s := &scriptedLeaser{answers: []error{errTransientLease, errTransientLease, errTransientLease}}
	l, clock := newTestLease(s)
	l.lastOK = clock.Now()
	done := runAsync(func() error { return l.keep(context.Background()) })
	for i := 1; i <= 2; i++ {
		clock.WaitTimer(t, LeaseEvery)
		clock.Advance(LeaseEvery)
		enginetest.Eventually(t, func() bool { return s.callCount() == i }, "renewal %d", i)
	}
	select {
	case err := <-done:
		t.Fatalf("keep ended after 20 s: %v", err)
	default:
	}
	clock.WaitTimer(t, LeaseEvery)
	clock.Advance(LeaseEvery)
	if err := wait(t, done); !errors.Is(err, ErrLeaseStale) {
		t.Fatalf("keep = %v", err)
	}
}

func TestKeepCutsARenewalThatHangsPastTheLifetime(t *testing.T) {
	s := &scriptedLeaser{}
	l, clock := newTestLease(s)
	l.lastOK = clock.Now()
	s.setBlock(make(chan struct{}))
	done := runAsync(func() error { return l.keep(context.Background()) })
	clock.WaitTimer(t, LeaseEvery)
	clock.Advance(LeaseEvery)
	clock.WaitTimer(t, LeaseTTL-LeaseEvery)
	clock.Advance(LeaseTTL - LeaseEvery - time.Second)
	select {
	case err := <-done:
		t.Fatalf("keep ended before the lifetime: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	clock.Advance(time.Second)
	if err := wait(t, done); !errors.Is(err, ErrLeaseStale) {
		t.Fatalf("keep = %v", err)
	}
}

func TestKeepMeasuresFromWhenTheSuccessfulCallWasSent(t *testing.T) {
	s := &scriptedLeaser{}
	l, clock := newTestLease(s)
	l.lastOK = clock.Now()
	release := make(chan struct{})
	s.setBlock(release)
	done := runAsync(func() error { return l.keep(context.Background()) })
	clock.WaitTimer(t, LeaseEvery)
	clock.Advance(LeaseEvery)
	sent := clock.Now()
	enginetest.Eventually(t, func() bool { return s.callCount() == 1 }, "the renewal to be sent")
	clock.Advance(5 * time.Second)
	close(release)
	enginetest.Eventually(t, func() bool { return clock.HasTimer(LeaseEvery) }, "the next renewal timer")
	if !l.lastOK.Equal(sent) {
		t.Fatalf("lastOK = %v, want the send time %v", l.lastOK, sent)
	}
	s.setBlock(nil)
	s.mu.Lock()
	s.answers = []error{errTransientLease, errTransientLease}
	s.mu.Unlock()
	for want := 2; want <= 3; want++ {
		clock.Advance(LeaseEvery)
		enginetest.Eventually(t, func() bool { return s.callCount() == want }, "renewal %d", want)
	}
	clock.WaitTimer(t, 5*time.Second)
	select {
	case err := <-done:
		t.Fatalf("keep ended %v after the send: %v", clock.Now().Sub(sent), err)
	case <-time.After(20 * time.Millisecond):
	}
	clock.Advance(5 * time.Second)
	if err := wait(t, done); !errors.Is(err, ErrLeaseStale) || clock.Now().Sub(sent) != LeaseTTL {
		t.Fatalf("keep = %v at %v after the send", err, clock.Now().Sub(sent))
	}
}

func TestReleaseUsesTheInstance(t *testing.T) {
	s := &scriptedLeaser{}
	l, _ := newTestLease(s)
	if err := l.release(context.Background()); err != nil || len(s.released) != 1 || s.released[0] != l.instance {
		t.Fatalf("release = %v, %v", err, s.released)
	}
}
