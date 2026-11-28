package publisher

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/transport"
	"github.com/comms-broker/gm-runner/internal/transport/transporttest"
)

func fastOptions() Options {
	return Options{MinBackoff: time.Millisecond, MaxBackoff: 4 * time.Millisecond}
}

func event(group string, n int) transport.Event {
	return transport.Event{
		Source:     "gm.runner",
		DetailType: "engine.state",
		Detail:     []byte(fmt.Sprintf(`{"group":%q,"n":%d}`, group, n)),
		Resources:  []string{group},
	}
}

func eventID(e transport.Event) string { return fmt.Sprintf("%s-%s", e.Resources[0], string(e.Detail)) }

func groupOf(e transport.Event) string { return e.Resources[0] }

func waitCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

type gate struct {
	inner transport.Bus

	mu      sync.Mutex
	blocked map[string]chan struct{}
	fails   map[string]int
	calls   map[string]int
}

func newGate(inner transport.Bus) *gate {
	return &gate{inner: inner, blocked: map[string]chan struct{}{}, fails: map[string]int{}, calls: map[string]int{}}
}

func (g *gate) block(group string) func() {
	ch := make(chan struct{})
	g.mu.Lock()
	g.blocked[group] = ch
	g.mu.Unlock()
	return func() { close(ch) }
}

func (g *gate) failGroup(group string, n int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.fails[group] += n
}

func (g *gate) Put(ctx context.Context, e transport.Event) error {
	group := groupOf(e)
	g.mu.Lock()
	g.calls[group]++
	ch := g.blocked[group]
	fail := g.fails[group] > 0
	if fail {
		g.fails[group]--
	}
	g.mu.Unlock()
	if ch != nil {
		select {
		case <-ch:
		case <-ctx.Done():
			return transport.Retryable("gate", ctx.Err())
		}
	}
	if fail {
		return transport.Retryable("gate", errors.New("scripted"))
	}
	return g.inner.Put(ctx, e)
}

type countingMetrics struct {
	sent, retried, dropped atomic.Int64
	depth                  atomic.Int64
}

func (c *countingMetrics) Sent()            { c.sent.Add(1) }
func (c *countingMetrics) Retried()         { c.retried.Add(1) }
func (c *countingMetrics) Dropped()         { c.dropped.Add(1) }
func (c *countingMetrics) QueueDepth(n int) { c.depth.Store(int64(n)) }

func groupOrder(events []transport.Event) map[string][]string {
	out := map[string][]string{}
	for _, e := range events {
		out[groupOf(e)] = append(out[groupOf(e)], string(e.Detail))
	}
	return out
}

func TestRetryBlocksOnlyItsGroup(t *testing.T) {
	bus := transporttest.NewBus()
	g := newGate(bus)
	g.failGroup("slow", 5)
	metrics := &countingMetrics{}
	opts := fastOptions()
	opts.Metrics = metrics
	p := New(g, opts)
	t.Cleanup(func() { _ = p.Close() })

	for i := range 3 {
		if err := p.Enqueue("slow", event("slow", i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 3 {
		if err := p.Enqueue("fast", event("fast", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Flush(waitCtx(t)); err != nil {
		t.Fatal(err)
	}
	delivered := bus.Events()
	got := groupOrder(delivered)
	if fmt.Sprint(got["slow"]) != `[{"group":"slow","n":0} {"group":"slow","n":1} {"group":"slow","n":2}]` || len(got["fast"]) != 3 || got["fast"][2] != `{"group":"fast","n":2}` {
		t.Fatalf("per-group order broken: %v", got)
	}
	if groupOf(delivered[0]) != "fast" {
		t.Fatalf("a retrying group delayed another group: first delivery %s", eventID(delivered[0]))
	}
	if metrics.sent.Load() != 6 || metrics.retried.Load() != 5 || metrics.dropped.Load() != 0 || metrics.depth.Load() != 0 {
		t.Fatalf("metrics sent=%d retried=%d dropped=%d depth=%d", metrics.sent.Load(), metrics.retried.Load(), metrics.dropped.Load(), metrics.depth.Load())
	}
}

type randomFailBus struct {
	inner    transport.Bus
	mu       sync.Mutex
	rnd      *rand.Rand
	failures atomic.Int64
}

func (r *randomFailBus) Put(ctx context.Context, e transport.Event) error {
	r.mu.Lock()
	roll := r.rnd.IntN(10)
	r.mu.Unlock()
	switch {
	case roll < 2:
		r.failures.Add(1)
		return transport.Retryable("flaky", errors.New("before send"))
	case roll < 3:
		r.failures.Add(1)
		if err := r.inner.Put(ctx, e); err != nil {
			return err
		}
		return transport.Retryable("flaky", errors.New("response lost"))
	}
	return r.inner.Put(ctx, e)
}

func TestOrderUnderConcurrentEnqueueAndRandomFailures(t *testing.T) {
	bus := transporttest.NewBus()
	flaky := &randomFailBus{inner: bus, rnd: rand.New(rand.NewPCG(1, 2))}
	p := New(flaky, fastOptions())
	t.Cleanup(func() { _ = p.Close() })

	const producers, groupsEach, perGroup = 4, 5, 20
	var wg sync.WaitGroup
	for w := range producers {
		wg.Go(func() {
			for i := range perGroup {
				for gi := range groupsEach {
					group := fmt.Sprintf("p%d-g%d", w, gi)
					if err := p.Enqueue(group, event(group, i)); err != nil {
						t.Error(err)
						return
					}
				}
			}
		})
	}
	wg.Wait()
	if err := p.Flush(waitCtx(t)); err != nil {
		t.Fatal(err)
	}
	seen := map[string][]string{}
	for _, e := range bus.Events() {
		seen[groupOf(e)] = append(seen[groupOf(e)], string(e.Detail))
	}
	if len(seen) != producers*groupsEach {
		t.Fatalf("%d groups delivered", len(seen))
	}
	for group, details := range seen {
		var distinct []string
		for _, d := range details {
			if len(distinct) == 0 || distinct[len(distinct)-1] != d {
				distinct = append(distinct, d)
			}
		}
		if len(distinct) != perGroup {
			t.Fatalf("group %s delivered %d distinct events", group, len(distinct))
		}
		for i, d := range distinct {
			if want := fmt.Sprintf(`{"group":%q,"n":%d}`, group, i); d != want {
				t.Fatalf("group %s out of order at %d: %v", group, i, distinct)
			}
		}
	}
	if flaky.failures.Load() == 0 {
		t.Fatal("no failures were injected")
	}
}

func TestPermanentFailureDropsAndContinues(t *testing.T) {
	bus := transporttest.NewBus()
	bus.FailNext(1, transporttest.FailPermanent)
	metrics := &countingMetrics{}
	var dropped []string
	var mu sync.Mutex
	opts := fastOptions()
	opts.Metrics = metrics
	opts.OnDrop = func(group string, err error) {
		mu.Lock()
		defer mu.Unlock()
		if !transport.IsPermanent(err) {
			t.Errorf("OnDrop err=%v", err)
		}
		dropped = append(dropped, group)
	}
	p := New(bus, opts)
	t.Cleanup(func() { _ = p.Close() })
	for i := range 2 {
		if err := p.Enqueue("g", event("g", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Flush(waitCtx(t)); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if d := bus.Events(); len(d) != 1 || string(d[0].Detail) != `{"group":"g","n":1}` || fmt.Sprint(dropped) != "[g]" {
		t.Fatalf("delivered %v dropped %v", d, dropped)
	}
	if metrics.dropped.Load() != 1 || metrics.sent.Load() != 1 {
		t.Fatalf("metrics dropped=%d sent=%d", metrics.dropped.Load(), metrics.sent.Load())
	}
}

type busFunc func(context.Context, transport.Event) error

func (f busFunc) Put(ctx context.Context, e transport.Event) error { return f(ctx, e) }

func TestUnclassifiedErrorsArePermanent(t *testing.T) {
	bus := transporttest.NewBus()
	unclassified := errors.New("unclassified")
	var calls atomic.Int64
	sink := busFunc(func(ctx context.Context, e transport.Event) error {
		if calls.Add(1) == 1 {
			return unclassified
		}
		return bus.Put(ctx, e)
	})
	var dropped atomic.Int64
	opts := fastOptions()
	opts.OnDrop = func(_ string, err error) {
		if !errors.Is(err, unclassified) || !transport.IsPermanent(err) {
			t.Errorf("OnDrop err=%v", err)
		}
		dropped.Add(1)
	}
	p := New(sink, opts)
	t.Cleanup(func() { _ = p.Close() })
	for i := range 2 {
		if err := p.Enqueue("g", event("g", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Flush(waitCtx(t)); err != nil {
		t.Fatal(err)
	}
	if d := bus.Events(); len(d) != 1 || string(d[0].Detail) != `{"group":"g","n":1}` || calls.Load() != 2 || dropped.Load() != 1 {
		t.Fatalf("delivered=%v calls=%d dropped=%d", d, calls.Load(), dropped.Load())
	}
}

func TestEnqueueBounds(t *testing.T) {
	g := newGate(transporttest.NewBus())
	release := g.block("g")
	defer release()
	opts := fastOptions()
	opts.MaxItems = 2
	p := New(g, opts)
	t.Cleanup(func() { _ = p.Close() })
	for i := range 2 {
		if err := p.Enqueue("g", event("g", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Enqueue("g", event("g", 2)); !errors.Is(err, ErrFull) {
		t.Fatalf("third enqueue = %v, want ErrFull", err)
	}
	if p.Depth() != 2 {
		t.Fatalf("depth = %d", p.Depth())
	}

	bytesOpts := fastOptions()
	bytesOpts.MaxBytes = 60
	pb := New(g, bytesOpts)
	t.Cleanup(func() { _ = pb.Close() })
	big := event("g", 0)
	big.Detail = []byte(`{"pad":"0123456789012345678901234567890123456789"}`)
	if err := pb.Enqueue("g", big); !errors.Is(err, ErrFull) {
		t.Fatalf("oversized enqueue = %v, want ErrFull", err)
	}
}

func TestFlushWaitsOnlyForEarlierItems(t *testing.T) {
	bus := transporttest.NewBus()
	g := newGate(bus)
	p := New(g, fastOptions())
	t.Cleanup(func() { _ = p.Close() })
	if err := p.Enqueue("a", event("a", 0)); err != nil {
		t.Fatal(err)
	}
	if err := p.Flush(waitCtx(t)); err != nil {
		t.Fatal(err)
	}
	release := g.block("b")
	defer release()
	if err := p.Enqueue("b", event("b", 0)); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	if err := p.Flush(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Flush with a blocked item = %v", err)
	}
	if len(bus.Events()) != 1 {
		t.Fatalf("delivered %d", len(bus.Events()))
	}
}

func TestFlushIgnoresLaterItems(t *testing.T) {
	g := newGate(transporttest.NewBus())
	releaseA := g.block("a")
	p := New(g, fastOptions())
	t.Cleanup(func() { _ = p.Close() })
	if err := p.Enqueue("a", event("a", 0)); err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	target := p.seq
	p.mu.Unlock()
	done := make(chan error, 1)
	ctx := waitCtx(t)
	go func() { done <- p.waitFor(ctx, target) }()
	releaseB := g.block("b")
	defer releaseB()
	if err := p.Enqueue("b", event("b", 0)); err != nil {
		t.Fatal(err)
	}
	releaseA()
	if err := <-done; err != nil {
		t.Fatalf("Flush = %v", err)
	}
}

func TestCloseDiscardsPending(t *testing.T) {
	g := newGate(transporttest.NewBus())
	release := g.block("g")
	defer release()
	metrics := &countingMetrics{}
	opts := fastOptions()
	opts.Metrics = metrics
	p := New(g, opts)
	for i := range 3 {
		if err := p.Enqueue("g", event("g", i)); err != nil {
			t.Fatal(err)
		}
	}
	flushed := make(chan error, 1)
	go func() { flushed <- p.Flush(context.Background()) }()
	err := p.Close()
	var unsent *UnsentError
	if !errors.As(err, &unsent) || unsent.N != 3 {
		t.Fatalf("Close = %v, want 3 unsent", err)
	}
	if err := <-flushed; !errors.Is(err, ErrClosed) {
		t.Fatalf("Flush during Close = %v", err)
	}
	if err := p.Enqueue("g", event("g", 9)); !errors.Is(err, ErrClosed) {
		t.Fatalf("Enqueue after Close = %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("second Close = %v", err)
	}
	if metrics.dropped.Load() != 3 || metrics.depth.Load() != 0 {
		t.Fatalf("metrics dropped=%d depth=%d", metrics.dropped.Load(), metrics.depth.Load())
	}
}

func TestEnqueueRejections(t *testing.T) {
	p := New(transporttest.NewBus(), fastOptions())
	t.Cleanup(func() { _ = p.Close() })
	if err := p.Enqueue("", event("g", 0)); !errors.Is(err, transport.ErrInvalid) {
		t.Fatalf("empty group = %v", err)
	}
	if err := p.Enqueue("g", transport.Event{Source: "gm.runner", DetailType: "t", Detail: []byte(`[]`)}); !errors.Is(err, transport.ErrInvalid) {
		t.Fatalf("invalid event = %v", err)
	}
	noBus := New(nil, fastOptions())
	t.Cleanup(func() { _ = noBus.Close() })
	if err := noBus.Enqueue("g", event("g", 0)); !errors.Is(err, ErrNoBus) {
		t.Fatalf("no bus = %v", err)
	}
	if p.Depth() != 0 {
		t.Fatalf("rejected events were queued: depth %d", p.Depth())
	}
}

func TestEnqueueCopiesEvent(t *testing.T) {
	bus := transporttest.NewBus()
	g := newGate(bus)
	release := g.block("g")
	p := New(g, fastOptions())
	t.Cleanup(func() { _ = p.Close() })
	e := event("g", 0)
	if err := p.Enqueue("g", e); err != nil {
		t.Fatal(err)
	}
	e.Detail[2] = 'X'
	e.Resources[0] = "mutated"
	release()
	if err := p.Flush(waitCtx(t)); err != nil {
		t.Fatal(err)
	}
	got := bus.Events()[0]
	if string(got.Detail) != `{"group":"g","n":0}` || got.Resources[0] != "g" {
		t.Fatalf("publisher kept a reference to the caller's event: %s %v", got.Detail, got.Resources)
	}
}

func TestBackoff(t *testing.T) {
	lo, hi := 100*time.Millisecond, time.Second
	maxJitter := func(n int64) int64 { return n - 1 }
	noJitter := func(int64) int64 { return 0 }
	for attempt, want := range map[int]time.Duration{1: 100 * time.Millisecond, 2: 200 * time.Millisecond, 4: 800 * time.Millisecond, 5: time.Second, 60: time.Second} {
		if got := backoff(attempt, lo, hi, maxJitter); got != want {
			t.Errorf("backoff(%d) upper = %v, want %v", attempt, got, want)
		}
		if got := backoff(attempt, lo, hi, noJitter); got != want/2 {
			t.Errorf("backoff(%d) lower = %v, want %v", attempt, got, want/2)
		}
	}
}

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func clockOptions(clock *transporttest.Clock) Options {
	return Options{
		MinBackoff: 100 * time.Millisecond,
		MaxBackoff: 300 * time.Millisecond,
		Jitter:     func(n int64) int64 { return n - 1 },
		Clock:      clock,
	}
}

func expectDeadline(t *testing.T, clock *transporttest.Clock, want time.Time) {
	t.Helper()
	if err := clock.WaitPending(waitCtx(t), 1); err != nil {
		t.Fatal(err)
	}
	if got, _ := clock.NextDeadline(); !got.Equal(want) {
		t.Fatalf("next retry at +%v, want +%v", got.Sub(epoch), want.Sub(epoch))
	}
}

func TestRetriesFollowCappedBackoffOnTheInjectedClock(t *testing.T) {
	clock := transporttest.NewClock(epoch)
	bus := transporttest.NewBus()
	bus.FailNext(4, transporttest.FailRetryable)
	metrics := &countingMetrics{}
	opts := clockOptions(clock)
	opts.Metrics = metrics
	p := New(bus, opts)
	t.Cleanup(func() { _ = p.Close() })
	if err := p.Enqueue("g", event("g", 0)); err != nil {
		t.Fatal(err)
	}

	now := epoch
	for i, delay := range []time.Duration{100, 200, 300, 300} {
		delay *= time.Millisecond
		expectDeadline(t, clock, now.Add(delay))
		if bus.Calls() != i+1 {
			t.Fatalf("attempt %d: %d bus calls before the timer fired", i+1, bus.Calls())
		}
		clock.Advance(delay - time.Nanosecond)
		if bus.Calls() != i+1 || p.Depth() != 1 {
			t.Fatalf("attempt %d: retried %v early", i+1, time.Nanosecond)
		}
		clock.Advance(time.Nanosecond)
		now = now.Add(delay)
	}
	if err := p.Flush(waitCtx(t)); err != nil {
		t.Fatal(err)
	}
	if bus.Calls() != 5 || len(bus.Events()) != 1 || metrics.retried.Load() != 4 || metrics.sent.Load() != 1 || p.Depth() != 0 {
		t.Fatalf("calls=%d delivered=%d retried=%d sent=%d depth=%d", bus.Calls(), len(bus.Events()), metrics.retried.Load(), metrics.sent.Load(), p.Depth())
	}
	if clock.Pending() != 0 {
		t.Fatalf("%d timers left pending", clock.Pending())
	}
}

func TestJitterSpansHalfToFullDelay(t *testing.T) {
	for name, tc := range map[string]struct {
		jitter func(int64) int64
		want   time.Duration
	}{
		"lowest":  {func(int64) int64 { return 0 }, 50 * time.Millisecond},
		"highest": {func(n int64) int64 { return n - 1 }, 100 * time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			clock := transporttest.NewClock(epoch)
			bus := transporttest.NewBus()
			bus.FailNext(1, transporttest.FailRetryable)
			opts := clockOptions(clock)
			opts.Jitter = tc.jitter
			p := New(bus, opts)
			t.Cleanup(func() { _ = p.Close() })
			if err := p.Enqueue("g", event("g", 0)); err != nil {
				t.Fatal(err)
			}
			expectDeadline(t, clock, epoch.Add(tc.want))
		})
	}
}

func TestBackoffResetsAfterSuccess(t *testing.T) {
	clock := transporttest.NewClock(epoch)
	bus := transporttest.NewBus()
	bus.FailNext(2, transporttest.FailRetryable)
	p := New(bus, clockOptions(clock))
	t.Cleanup(func() { _ = p.Close() })
	if err := p.Enqueue("g", event("g", 0)); err != nil {
		t.Fatal(err)
	}
	expectDeadline(t, clock, epoch.Add(100*time.Millisecond))
	clock.Advance(100 * time.Millisecond)
	expectDeadline(t, clock, epoch.Add(300*time.Millisecond))
	clock.Advance(200 * time.Millisecond)
	if err := p.Flush(waitCtx(t)); err != nil {
		t.Fatal(err)
	}

	bus.FailNext(1, transporttest.FailRetryable)
	if err := p.Enqueue("g", event("g", 1)); err != nil {
		t.Fatal(err)
	}
	expectDeadline(t, clock, epoch.Add(400*time.Millisecond))
}

func TestWaitingGroupDoesNotBlockOthersOrNeedTheClock(t *testing.T) {
	clock := transporttest.NewClock(epoch)
	bus := transporttest.NewBus()
	g := newGate(bus)
	g.failGroup("slow", 1)
	p := New(g, clockOptions(clock))
	t.Cleanup(func() { _ = p.Close() })
	if err := p.Enqueue("slow", event("slow", 0)); err != nil {
		t.Fatal(err)
	}
	expectDeadline(t, clock, epoch.Add(100*time.Millisecond))
	for i := range 3 {
		if err := p.Enqueue("fast", event("fast", i)); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for p.Depth() != 1 {
		select {
		case <-ctx.Done():
			t.Fatalf("fast group stalled behind a waiting group: depth %d", p.Depth())
		case <-time.After(time.Millisecond):
		}
	}
	expectDeadline(t, clock, epoch.Add(100*time.Millisecond))
	clock.Advance(100 * time.Millisecond)
	if err := p.Flush(waitCtx(t)); err != nil {
		t.Fatal(err)
	}
	if got := groupOrder(bus.Events()); len(got["slow"]) != 1 || len(got["fast"]) != 3 {
		t.Fatalf("delivered %v", got)
	}
}

func TestCloseStopsPendingRetryTimer(t *testing.T) {
	clock := transporttest.NewClock(epoch)
	bus := transporttest.NewBus()
	bus.FailNext(1, transporttest.FailRetryable)
	p := New(bus, clockOptions(clock))
	if err := p.Enqueue("g", event("g", 0)); err != nil {
		t.Fatal(err)
	}
	expectDeadline(t, clock, epoch.Add(100*time.Millisecond))
	var unsent *UnsentError
	if err := p.Close(); !errors.As(err, &unsent) || unsent.N != 1 {
		t.Fatalf("Close = %v", err)
	}
	if clock.Pending() != 0 || len(bus.Events()) != 0 {
		t.Fatalf("pending timers %d, delivered %d", clock.Pending(), len(bus.Events()))
	}
}

func TestDefaultClockIsTheSystemClock(t *testing.T) {
	p := New(transporttest.NewBus(), Options{})
	t.Cleanup(func() { _ = p.Close() })
	if p.opts.Clock != transport.SystemClock || p.opts.MinBackoff != DefaultMinBackoff || p.opts.MaxBackoff != DefaultMaxBackoff {
		t.Fatalf("defaults not applied: %+v", p.opts)
	}
}
