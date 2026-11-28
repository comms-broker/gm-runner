// Package publisher sends bus events from a bounded in-memory outbox with per-group FIFO order and capped, jittered retry.
package publisher

import (
	"bytes"
	"container/list"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/comms-broker/gm-runner/internal/transport"
)

var (
	ErrFull   = errors.New("publisher: outbox full")
	ErrClosed = errors.New("publisher: closed")
	ErrNoBus  = errors.New("publisher: no bus configured")
)

type UnsentError struct {
	N int
}

func (e *UnsentError) Error() string {
	return fmt.Sprintf("publisher: closed with %d unsent items", e.N)
}

type Metrics interface {
	Sent()
	Retried()
	Dropped()
	QueueDepth(n int)
}

type Options struct {
	MaxItems    int
	MaxBytes    int
	MinBackoff  time.Duration
	MaxBackoff  time.Duration
	SendTimeout time.Duration
	Metrics     Metrics
	OnDrop      func(group string, err error)
	Jitter      func(n int64) int64
	Clock       transport.Clock
}

const (
	DefaultMaxItems    = 1024
	DefaultMaxBytes    = 16 << 20
	DefaultMinBackoff  = 100 * time.Millisecond
	DefaultMaxBackoff  = 30 * time.Second
	DefaultSendTimeout = 30 * time.Second
)

type entry struct {
	seq   uint64
	size  int
	event transport.Event
}

type group struct {
	key       string
	items     []*entry
	attempts  int
	notBefore time.Time
}

type Publisher struct {
	bus  transport.Bus
	opts Options

	ctx    context.Context
	cancel context.CancelFunc
	wake   chan struct{}
	done   chan struct{}

	mu      sync.Mutex
	closed  bool
	seq     uint64
	depth   int
	bytes   int
	groups  map[string]*group
	ready   *list.List
	waiting []*group
	changed chan struct{}
}

func New(b transport.Bus, opts Options) *Publisher {
	if opts.MaxItems <= 0 {
		opts.MaxItems = DefaultMaxItems
	}
	if opts.MaxBytes <= 0 {
		opts.MaxBytes = DefaultMaxBytes
	}
	if opts.MinBackoff <= 0 {
		opts.MinBackoff = DefaultMinBackoff
	}
	if opts.MaxBackoff < opts.MinBackoff {
		opts.MaxBackoff = max(DefaultMaxBackoff, opts.MinBackoff)
	}
	if opts.SendTimeout <= 0 {
		opts.SendTimeout = DefaultSendTimeout
	}
	if opts.Metrics == nil {
		opts.Metrics = noMetrics{}
	}
	if opts.Jitter == nil {
		opts.Jitter = rand.Int64N
	}
	if opts.Clock == nil {
		opts.Clock = transport.SystemClock
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &Publisher{
		bus:     b,
		opts:    opts,
		ctx:     ctx,
		cancel:  cancel,
		wake:    make(chan struct{}, 1),
		done:    make(chan struct{}),
		groups:  make(map[string]*group),
		ready:   list.New(),
		changed: make(chan struct{}),
	}
	go p.run()
	return p
}

func (p *Publisher) Enqueue(groupKey string, e transport.Event) error {
	if p.bus == nil {
		return ErrNoBus
	}
	if groupKey == "" {
		return transport.Permanent("publisher enqueue", fmt.Errorf("%w: empty group", transport.ErrInvalid))
	}
	if err := transport.ValidateEvent(e); err != nil {
		return err
	}
	e.Detail = bytes.Clone(e.Detail)
	e.Resources = slices.Clone(e.Resources)
	size := len(e.Source) + len(e.DetailType) + len(e.Detail)
	for _, r := range e.Resources {
		size += len(r)
	}
	return p.enqueue(groupKey, &entry{size: size, event: e})
}

func (p *Publisher) enqueue(key string, e *entry) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrClosed
	}
	if p.depth+1 > p.opts.MaxItems || p.bytes+e.size > p.opts.MaxBytes {
		p.mu.Unlock()
		return ErrFull
	}
	p.seq++
	e.seq = p.seq
	p.depth++
	p.bytes += e.size
	p.opts.Metrics.QueueDepth(p.depth)
	g, ok := p.groups[key]
	if !ok {
		g = &group{key: key}
		p.groups[key] = g
		p.ready.PushBack(g)
	}
	g.items = append(g.items, e)
	p.mu.Unlock()
	if !ok {
		select {
		case p.wake <- struct{}{}:
		default:
		}
	}
	return nil
}

func (p *Publisher) Depth() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.depth
}

func (p *Publisher) Flush(ctx context.Context) error {
	p.mu.Lock()
	target := p.seq
	p.mu.Unlock()
	return p.waitFor(ctx, target)
}

func (p *Publisher) waitFor(ctx context.Context, target uint64) error {
	p.mu.Lock()
	for {
		if p.closed {
			p.mu.Unlock()
			return ErrClosed
		}
		if p.minPendingLocked() > target {
			p.mu.Unlock()
			return nil
		}
		ch := p.changed
		p.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
		p.mu.Lock()
	}
}

func (p *Publisher) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	p.broadcastLocked()
	p.mu.Unlock()
	p.cancel()
	<-p.done

	p.mu.Lock()
	unsent := p.depth
	p.groups = make(map[string]*group)
	p.ready.Init()
	p.waiting = nil
	p.depth, p.bytes = 0, 0
	p.opts.Metrics.QueueDepth(0)
	p.mu.Unlock()
	for range unsent {
		p.opts.Metrics.Dropped()
	}
	if unsent > 0 {
		return &UnsentError{N: unsent}
	}
	return nil
}

func (p *Publisher) run() {
	defer close(p.done)
	for {
		g, e, ok := p.next()
		if !ok {
			return
		}
		p.complete(g, e, p.send(e))
	}
}

func (p *Publisher) next() (*group, *entry, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for {
		if p.closed {
			return nil, nil, false
		}
		now := p.opts.Clock.Now()
		earliest := p.promoteLocked(now)
		if front := p.ready.Front(); front != nil {
			g := p.ready.Remove(front).(*group)
			return g, g.items[0], true
		}
		p.mu.Unlock()
		p.sleep(earliest)
		p.mu.Lock()
	}
}

func (p *Publisher) promoteLocked(now time.Time) time.Time {
	var earliest time.Time
	kept := p.waiting[:0]
	for _, g := range p.waiting {
		if !g.notBefore.After(now) {
			p.ready.PushBack(g)
			continue
		}
		if earliest.IsZero() || g.notBefore.Before(earliest) {
			earliest = g.notBefore
		}
		kept = append(kept, g)
	}
	clear(p.waiting[len(kept):])
	p.waiting = kept
	return earliest
}

func (p *Publisher) sleep(until time.Time) {
	var timeout <-chan time.Time
	if !until.IsZero() {
		t := p.opts.Clock.NewTimer(until.Sub(p.opts.Clock.Now()))
		defer t.Stop()
		timeout = t.C()
	}
	select {
	case <-p.wake:
	case <-timeout:
	case <-p.ctx.Done():
	}
}

func (p *Publisher) send(e *entry) error {
	ctx, cancel := context.WithTimeout(p.ctx, p.opts.SendTimeout)
	defer cancel()
	return p.bus.Put(ctx, e.event)
}

func (p *Publisher) complete(g *group, e *entry, err error) {
	if err != nil && !isPermanent(err) {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.closed {
			return
		}
		g.attempts++
		g.notBefore = p.opts.Clock.Now().Add(backoff(g.attempts, p.opts.MinBackoff, p.opts.MaxBackoff, p.opts.Jitter))
		p.waiting = append(p.waiting, g)
		p.opts.Metrics.Retried()
		return
	}
	if err == nil {
		p.opts.Metrics.Sent()
	} else {
		p.opts.Metrics.Dropped()
		if p.opts.OnDrop != nil {
			p.opts.OnDrop(g.key, err)
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	g.items[0] = nil
	g.items = g.items[1:]
	g.attempts = 0
	p.depth--
	p.bytes -= e.size
	p.opts.Metrics.QueueDepth(p.depth)
	switch {
	case len(g.items) == 0:
		delete(p.groups, g.key)
	case !p.closed:
		p.ready.PushBack(g)
	}
	p.broadcastLocked()
}

func (p *Publisher) minPendingLocked() uint64 {
	low := ^uint64(0)
	for _, g := range p.groups {
		if len(g.items) > 0 && g.items[0].seq < low {
			low = g.items[0].seq
		}
	}
	return low
}

func (p *Publisher) broadcastLocked() {
	close(p.changed)
	p.changed = make(chan struct{})
}

func isPermanent(err error) bool {
	var perm *transport.PermanentError
	return errors.As(err, &perm)
}

func backoff(attempt int, lo, hi time.Duration, jitter func(int64) int64) time.Duration {
	d := lo
	for i := 1; i < attempt && d < hi; i++ {
		d *= 2
	}
	d = min(d, hi)
	half := d / 2
	return half + time.Duration(jitter(int64(d-half)+1))
}

type noMetrics struct{}

func (noMetrics) Sent()          {}
func (noMetrics) Retried()       {}
func (noMetrics) Dropped()       {}
func (noMetrics) QueueDepth(int) {}
