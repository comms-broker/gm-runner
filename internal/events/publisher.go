package events

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
	eventsv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/events/v1"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/metrics"
	"github.com/comms-broker/gm-runner/internal/rpc"
	"github.com/comms-broker/gm-runner/internal/safego"
)

const (
	DefaultCapacity    = 256
	DefaultBackoffBase = 250 * time.Millisecond
	DefaultBackoffCap  = 30 * time.Second
	DefaultPutTimeout  = 10 * time.Second
)

var ErrClosed = errors.New("events: publisher closed")

type Bus interface {
	Put(ctx context.Context, source, detailType string, detail []byte) error
}

type Clock interface {
	Now() time.Time
	After(d time.Duration) <-chan time.Time
}

type Metrics interface {
	EventPublished(eventType string)
	EventDropped(eventType string)
}

type registryMetrics struct{ events *metrics.CounterVec }

func NewMetrics(reg *metrics.Registry) Metrics {
	return registryMetrics{events: reg.CounterVec("commsbroker_runner_events_total", "Bus events by type and result.", "type", "result")}
}

func (m registryMetrics) EventPublished(t string) { m.events.With(t, "published").Inc() }
func (m registryMetrics) EventDropped(t string)   { m.events.With(t, "dropped").Inc() }

type nopMetrics struct{}

func (nopMetrics) EventPublished(string) {}
func (nopMetrics) EventDropped(string)   {}

type Options struct {
	Bus           Bus
	TenantID      string
	AccountID     string
	RunnerVersion string
	Capacity      int
	Clock         Clock
	NewID         func() string
	Retryable     func(error) bool
	BackoffBase   time.Duration
	BackoffCap    time.Duration
	PutTimeout    time.Duration
	Metrics       Metrics
	Logger        *slog.Logger
}

type item struct {
	ev     *eventsv1.Event
	detail []byte
}

type Publisher struct {
	bus       Bus
	build     Builder
	capacity  int
	clock     Clock
	retryable func(error) bool
	base      time.Duration
	limit     time.Duration
	timeout   time.Duration
	metrics   Metrics
	log       *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	wake   chan struct{}
	done   chan struct{}
	once   sync.Once

	mu       sync.Mutex
	queue    []item
	inflight bool
	closed   bool
	idle     chan struct{}
}

type systemClock struct{}

func (systemClock) Now() time.Time                         { return time.Now() }
func (systemClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

func New(o Options) (*Publisher, error) {
	if o.Bus == nil {
		return nil, errors.New("events: Options.Bus is required")
	}
	if o.TenantID == "" || o.AccountID == "" {
		return nil, errors.New("events: Options.TenantID and Options.AccountID are required")
	}
	if o.Capacity <= 0 {
		o.Capacity = DefaultCapacity
	}
	if o.Clock == nil {
		o.Clock = systemClock{}
	}
	if o.Retryable == nil {
		o.Retryable = DefaultRetryable
	}
	if o.BackoffBase <= 0 {
		o.BackoffBase = DefaultBackoffBase
	}
	if o.BackoffCap < o.BackoffBase {
		o.BackoffCap = max(DefaultBackoffCap, o.BackoffBase)
	}
	if o.PutTimeout <= 0 {
		o.PutTimeout = DefaultPutTimeout
	}
	if o.Metrics == nil {
		o.Metrics = nopMetrics{}
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	ctx, cancel := context.WithCancel(context.Background())
	idle := make(chan struct{})
	close(idle)
	p := &Publisher{
		bus:       o.Bus,
		build:     Builder{TenantID: o.TenantID, AccountID: o.AccountID, RunnerVersion: o.RunnerVersion, Now: o.Clock.Now, NewID: o.NewID},
		capacity:  o.Capacity,
		clock:     o.Clock,
		retryable: o.Retryable,
		base:      o.BackoffBase,
		limit:     o.BackoffCap,
		timeout:   o.PutTimeout,
		metrics:   o.Metrics,
		log:       o.Logger,
		ctx:       ctx,
		cancel:    cancel,
		wake:      make(chan struct{}, 1),
		done:      make(chan struct{}),
		queue:     make([]item, 0, o.Capacity),
		idle:      idle,
	}
	safego.Go("events.publisher", p.run)
	return p, nil
}

type retryableError interface {
	error
	Retryable() bool
}

func DefaultRetryable(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, safego.ErrPanicked) {
		return false
	}
	if r, ok := errors.AsType[retryableError](err); ok {
		return r.Retryable()
	}
	return true
}

func (p *Publisher) StateChanged(st engine.Status) { p.enqueue(p.build.EngineState(st)) }

func (p *Publisher) PairingIssued(expiresAt time.Time) { p.enqueue(p.build.PairingQR(expiresAt)) }

func (p *Publisher) PairingSucceeded(string) { p.enqueue(p.build.PairingSucceeded()) }

func (p *Publisher) PairingRejected(reason engine.RejectReason) {
	p.enqueue(p.build.PairingRejected(rpc.PairRejection(reason)))
}

func (p *Publisher) PairingRefused(reason runnerv1.PairRejection) {
	p.enqueue(p.build.PairingRejected(reason))
}

func (p *Publisher) enqueue(ev *eventsv1.Event) {
	detail, err := Marshal(ev)
	if err != nil {
		p.dropped(ev.GetType(), "encode_failed")
		return
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		p.dropped(ev.GetType(), "closed")
		return
	}
	if len(p.queue) >= p.capacity {
		victim := -1
		for i, it := range p.queue {
			if it.ev.GetType() == TypeEngineState {
				victim = i
				break
			}
		}
		if victim < 0 {
			p.mu.Unlock()
			p.dropped(ev.GetType(), "queue_full")
			return
		}
		copy(p.queue[victim:], p.queue[victim+1:])
		p.queue[len(p.queue)-1] = item{}
		p.queue = p.queue[:len(p.queue)-1]
		defer p.dropped(TypeEngineState, "superseded")
	}
	p.queue = append(p.queue, item{ev: ev, detail: detail})
	if !p.inflight && len(p.queue) == 1 {
		p.idle = make(chan struct{})
	}
	p.mu.Unlock()
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func (p *Publisher) dropped(eventType, why string) {
	p.metrics.EventDropped(eventType)
	p.log.Warn("event dropped", slog.String("event", "event_dropped"), slog.String("type", eventType), slog.String("why", why))
}

func (p *Publisher) next() (item, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.queue) == 0 {
		return item{}, false
	}
	it := p.queue[0]
	copy(p.queue, p.queue[1:])
	p.queue[len(p.queue)-1] = item{}
	p.queue = p.queue[:len(p.queue)-1]
	p.inflight = true
	return it, true
}

func (p *Publisher) settle() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.inflight = false
	if len(p.queue) == 0 {
		close(p.idle)
	}
}

func (p *Publisher) run() {
	defer close(p.done)
	for {
		it, ok := p.next()
		if !ok {
			select {
			case <-p.ctx.Done():
				return
			case <-p.wake:
				continue
			}
		}
		p.deliver(it)
		p.settle()
		if p.ctx.Err() != nil {
			return
		}
	}
}

func (p *Publisher) deliver(it item) {
	eventType := it.ev.GetType()
	for attempt := 1; ; attempt++ {
		err := safego.Call("events.put", func() error {
			ctx, cancel := context.WithTimeout(p.ctx, p.timeout)
			defer cancel()
			return p.bus.Put(ctx, Source, eventType, it.detail)
		})
		if err == nil {
			p.metrics.EventPublished(eventType)
			return
		}
		if p.ctx.Err() != nil {
			p.dropped(eventType, "closed")
			return
		}
		if !p.retryable(err) {
			p.dropped(eventType, "permanent_failure")
			return
		}
		p.log.Warn("event put failed, retrying", slog.String("event", "event_retry"), slog.String("type", eventType), slog.Int("attempt", attempt))
		select {
		case <-p.ctx.Done():
			p.dropped(eventType, "closed")
			return
		case <-p.clock.After(p.backoff(attempt)):
		}
	}
}

func (p *Publisher) backoff(attempt int) time.Duration {
	d := p.base
	for i := 1; i < attempt && d < p.limit; i++ {
		d *= 2
	}
	return min(d, p.limit)
}

func (p *Publisher) Flush(ctx context.Context) error {
	p.mu.Lock()
	idle := p.idle
	p.mu.Unlock()
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-p.done:
		select {
		case <-idle:
			return nil
		default:
			return ErrClosed
		}
	}
}

func (p *Publisher) Close() error {
	p.once.Do(func() {
		p.mu.Lock()
		p.closed = true
		p.mu.Unlock()
		p.cancel()
		<-p.done
		p.mu.Lock()
		for _, it := range p.queue {
			p.dropped(it.ev.GetType(), "closed")
		}
		p.queue = nil
		p.mu.Unlock()
	})
	return nil
}
