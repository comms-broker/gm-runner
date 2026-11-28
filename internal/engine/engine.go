package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/comms-broker/gm-runner/internal/metrics"
	"github.com/comms-broker/gm-runner/internal/safego"
)

type State string

const (
	StateUnpaired     State = "unpaired"
	StateConnecting   State = "connecting"
	StateConnected    State = "connected"
	StateDisconnected State = "disconnected"
)

type Reason string

const (
	ReasonNone             Reason = ""
	ReasonLoggedOut        Reason = "logged_out"
	ReasonReplaced         Reason = "replaced"
	ReasonConnectFailure   Reason = "connect_failure"
	ReasonOwnerMismatch    Reason = "owner_mismatch"
	ReasonPhoneUnreachable Reason = "phone_unreachable"
	ReasonOutdated         Reason = "outdated"
	ReasonRestartBudget    Reason = "restart_budget"
	reasonShutdown         Reason = "shutdown"
)

type Status struct {
	State    State
	Reason   Reason
	Paired   bool
	Identity string
	Since    time.Time
}

const (
	MaxRecentStarts  = 5
	PairTimeout      = 5 * time.Minute
	OwnerCheckWindow = 60 * time.Second
	ReconnectBase    = 2 * time.Second
	ReconnectCap     = 5 * time.Minute
	StableAfter      = time.Minute
	LogoutTimeout    = 30 * time.Second
	MaxSendText      = 64 << 10
	maxSendIDLen     = 128
	maxCookies       = 64
	maxCookieBytes   = 4096
)

type Options struct {
	Client   Client
	Owner    string
	Notifier Notifier
	Sink     func(Event) bool
	Logger   *slog.Logger
	Metrics  *metrics.Registry
	Clock    Clock
	Jitter   func(time.Duration) time.Duration
}

type Engine struct {
	client       Client
	owner        string
	notify       Notifier
	sink         func(Event) bool
	log          *slog.Logger
	clock        Clock
	jitter       func(time.Duration) time.Duration
	paired       *metrics.Gauge
	connected    *metrics.Gauge
	stateGauge   *metrics.GaugeVec
	refusedTotal *metrics.CounterVec
	droppedTotal *metrics.CounterVec
	attempts     *metrics.Counter
	stateLabel   [2]string
	flight       inflight

	inbox     *queue
	notes     *queue
	actorDone chan struct{}
	notesDone chan struct{}
	stopOnce  sync.Once

	snap     atomic.Pointer[Status]
	started  atomic.Bool
	stopped  atomic.Bool
	draining atomic.Bool
	sending  atomic.Bool

	admit admission
	sv    supervisor
}

func New(o Options) (*Engine, error) {
	if o.Client == nil {
		return nil, errors.New("engine: Options.Client is required")
	}
	owner, ok := NormalizeE164(o.Owner)
	if !ok {
		return nil, ErrInvalidOwner
	}
	if o.Notifier == nil {
		o.Notifier = NopNotifier{}
	}
	if o.Sink == nil {
		o.Sink = func(Event) bool { return true }
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.Metrics == nil {
		o.Metrics = metrics.NewRegistry()
	}
	if o.Clock == nil {
		o.Clock = SystemClock()
	}
	if o.Jitter == nil {
		o.Jitter = RandomJitter
	}
	e := &Engine{
		client: o.Client, owner: owner, notify: o.Notifier, sink: o.Sink, log: o.Logger, clock: o.Clock, jitter: o.Jitter,
		paired:       o.Metrics.Gauge("commsbroker_runner_paired", "1 while a Google Messages session is paired, 0 otherwise."),
		connected:    o.Metrics.Gauge("commsbroker_runner_connected", "1 while the engine is connected to Google Messages, 0 otherwise."),
		stateGauge:   o.Metrics.GaugeVec("commsbroker_runner_engine_state", "1 for the engine's current state and disconnect reason, 0 for states it has left.", "state", "reason"),
		refusedTotal: o.Metrics.CounterVec("commsbroker_runner_ingest_refused_total", "Events refused and left unacknowledged for redelivery, by reason.", "reason"),
		droppedTotal: o.Metrics.CounterVec("commsbroker_runner_ingest_dropped_total", "Payloads the client dropped on purpose and acknowledged, by reason.", "reason"),
		attempts:     o.Metrics.Counter("commsbroker_runner_connect_attempts_total", "Connection attempts to Google Messages, the first one and every retry."),
		inbox:        newQueue(), notes: newQueue(), actorDone: make(chan struct{}), notesDone: make(chan struct{}),
	}
	e.flight.init()
	e.sv.state, e.sv.since = StateUnpaired, o.Clock.Now()
	e.publish0()
	go e.inbox.run(e.actorDone)
	go e.notes.run(e.notesDone)
	return e, nil
}

func (e *Engine) Status() Status { return *e.snap.Load() }

func (e *Engine) Owner() string { return e.owner }

func (e *Engine) Start(ctx context.Context, recentStarts int) error {
	if e.stopped.Load() {
		return ErrStopped
	}
	if !e.started.CompareAndSwap(false, true) {
		return ErrAlreadyStarted
	}
	cancel := e.client.OnEvent(e.onClientEvent)
	base, stopBase := context.WithCancel(context.WithoutCancel(ctx))
	began := false
	if !e.call(func() { began = e.begin(base, stopBase, cancel, recentStarts) }) || !began {
		cancel()
		stopBase()
		return ErrStopped
	}
	go func() {
		select {
		case <-ctx.Done():
			e.Stop()
		case <-base.Done():
		}
	}()
	return nil
}

func (e *Engine) Stop() {
	e.stopOnce.Do(func() {
		e.stopped.Store(true)
		e.call(e.shutdown)
		e.inbox.close()
		<-e.actorDone
		e.notes.close()
		<-e.notesDone
	})
}

func (e *Engine) PairQR(ctx context.Context) (string, error) {
	return e.pair(ctx, func(pctx context.Context, epoch uint64) (string, time.Time, error) {
		return e.client.PairQR(pctx, epoch)
	}, false)
}

func (e *Engine) PairGoogle(ctx context.Context, cookies map[string]string) (string, error) {
	if !validCookies(cookies) {
		return "", ErrInvalidCookies
	}
	jar := make(map[string]string, len(cookies))
	for k, v := range cookies {
		jar[k] = v
	}
	return e.pair(ctx, func(pctx context.Context, epoch uint64) (string, time.Time, error) {
		code, err := e.client.PairGoogle(pctx, epoch, jar)
		return code, time.Time{}, err
	}, true)
}

func validCookies(c map[string]string) bool {
	if len(c) == 0 || len(c) > maxCookies {
		return false
	}
	for k, v := range c {
		if k == "" || v == "" || len(k)+len(v) > maxCookieBytes || !cookieSafe(k) || !cookieSafe(v) {
			return false
		}
	}
	return true
}

func cookieSafe(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '!' || s[i] > '~' || s[i] == ';' {
			return false
		}
	}
	return true
}

func (e *Engine) pair(ctx context.Context, start func(context.Context, uint64) (string, time.Time, error), emoji bool) (string, error) {
	var (
		pctx  context.Context
		epoch uint64
		err   error
	)
	if !e.started.Load() {
		return "", ErrNotStarted
	}
	if !e.call(func() { pctx, epoch, err = e.beginPairing() }) {
		return "", ErrStopped
	}
	if err != nil {
		return "", err
	}
	type result struct {
		code    string
		expires time.Time
		err     error
	}
	done := make(chan result, 1)
	safego.Go("engine.pair", func() {
		var r result
		r.err = safego.Call("engine.pair", func() error {
			var err error
			r.code, r.expires, err = start(pctx, epoch)
			return err
		})
		done <- r
	})
	select {
	case r := <-done:
		if r.err != nil || r.code == "" {
			e.post(func() { e.endPairing(epoch, RejectEngineError) })
			if pctx.Err() != nil && ctx.Err() == nil {
				return "", ErrPairingCancelled
			}
			e.log.Warn("pairing failed", slog.String("event", "pair_failed"), slog.String("error_type", fmt.Sprintf("%T", r.err)))
			return "", ErrPairFailed
		}
		if emoji {
			e.post(func() { e.issued(epoch, func(n Notifier, deadline time.Time) { n.PairingEmoji(r.code, deadline) }) })
		} else {
			e.post(func() {
				e.issued(epoch, func(n Notifier, deadline time.Time) { n.PairingQR(r.code, earliest(r.expires, deadline)) })
			})
		}
		return r.code, nil
	case <-ctx.Done():
		e.post(func() { e.endPairing(epoch, RejectCancelled) })
		return "", ctx.Err()
	}
}

func earliest(t, limit time.Time) time.Time {
	if t.IsZero() || t.After(limit) {
		return limit
	}
	return t
}

func (e *Engine) CancelPair() {
	if !e.started.Load() {
		return
	}
	e.call(e.cancelPairing)
}

func (e *Engine) Connect() error {
	if !e.started.Load() {
		return ErrNotStarted
	}
	var err error
	if !e.call(func() { err = e.connect() }) {
		return ErrStopped
	}
	return err
}

func (e *Engine) Logout(ctx context.Context) error {
	if !e.started.Load() {
		return ErrNotStarted
	}
	var (
		done <-chan error
		err  error
	)
	if !e.call(func() { done, err = e.logout() }) {
		return ErrStopped
	}
	if err != nil || done == nil {
		return err
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Engine) Pending() int { return e.flight.count() }

func (e *Engine) Drain(ctx context.Context) error {
	e.draining.Store(true)
	return e.flight.wait(ctx)
}

func (e *Engine) Reconnect() error {
	if !e.started.Load() {
		return ErrNotStarted
	}
	var err error
	if !e.call(func() { err = e.reconnect() }) {
		return ErrStopped
	}
	return err
}

func validSend(req SendRequest) bool {
	switch {
	case !ValidWireID(req.ID):
		return false
	case req.Chat.IsZero():
		return false
	case strings.TrimSpace(req.Text) == "" || len(req.Text) > MaxSendText || !utf8.ValidString(req.Text):
		return false
	case len(req.ReplyTo) > maxSendIDLen || !printableASCII(req.ReplyTo):
		return false
	}
	return true
}

func (e *Engine) Send(ctx context.Context, req SendRequest) (Sent, error) {
	if !validSend(req) {
		return Sent{}, ErrInvalidSend
	}
	if !e.ready() {
		return Sent{}, ErrNotConnected
	}
	if !e.sending.CompareAndSwap(false, true) {
		return Sent{}, ErrSendBusy
	}
	defer e.sending.Store(false)
	var sent Sent
	err := safego.Call("engine.send", func() error {
		var err error
		sent, err = e.client.Send(ctx, req)
		return err
	})
	switch {
	case err == nil:
		if sent.ID == "" {
			sent.ID = req.ID
		}
		if sent.Chat.IsZero() {
			sent.Chat = req.Chat
		}
		if sent.Timestamp.IsZero() {
			sent.Timestamp = e.clock.Now()
		}
		return sent, nil
	case errors.Is(err, ErrNotConnected), errors.Is(err, ErrRecipientUnavailable), errors.Is(err, ErrRejected), errors.Is(err, ErrOutcomeUnknown):
		return Sent{}, err
	}
	return Sent{}, ErrOutcomeUnknown
}

func (e *Engine) ready() bool {
	st := e.Status()
	return st.State == StateConnected && st.Paired && e.admit.isOpen() && !e.stopped.Load()
}

func (e *Engine) RequestHistory(context.Context, HistoryRequest) error {
	return ErrUnsupported
}

func (e *Engine) FetchMedia(ctx context.Context, m Media, limits MediaLimits) (io.ReadCloser, error) {
	if m.validate() != nil {
		return nil, ErrInvalidMedia
	}
	limits = limits.withDefaults()
	if m.size > limits.MaxBytes {
		return nil, ErrMediaTooLarge
	}
	if e.stopped.Load() || !e.Status().Paired || !e.admit.isOpen() {
		return nil, ErrNotConnected
	}
	fctx, cancel := context.WithCancel(ctx)
	deadline := e.clock.After(limits.Deadline)
	result := make(chan openedMedia, 1)
	safego.Go("engine.media_open", func() {
		var r openedMedia
		r.err = safego.Call("engine.media", func() error {
			var err error
			r.body, err = e.client.FetchMedia(fctx, m)
			return err
		})
		result <- r
	})
	var r openedMedia
	select {
	case r = <-result:
	case <-deadline:
		cancel()
		go discardOpened(result)
		return nil, ErrMediaDeadline
	case <-ctx.Done():
		cancel()
		go discardOpened(result)
		return nil, ctx.Err()
	}
	switch {
	case r.err != nil:
		cancel()
		return nil, r.err
	case r.body == nil:
		cancel()
		return nil, ErrInvalidMedia
	}
	return newGuardedReader(r.body, cancel, e.clock, deadline, limits), nil
}

type openedMedia struct {
	body io.ReadCloser
	err  error
}

func discardOpened(result <-chan openedMedia) {
	if r := <-result; r.body != nil {
		_ = r.body.Close()
	}
}

func (e *Engine) call(fn func()) bool {
	done := make(chan struct{})
	if !e.inbox.push(func() {
		defer close(done)
		fn()
	}) {
		return false
	}
	<-done
	return true
}

func (e *Engine) post(fn func()) { e.inbox.push(fn) }

func (e *Engine) note(fn func(Notifier)) {
	n := e.notify
	e.notes.push(func() {
		_ = safego.Call("engine.notifier", func() error {
			fn(n)
			return nil
		})
	})
}

func (e *Engine) onClientEvent(ev Event) (taken bool) {
	defer func() {
		if v := recover(); v != nil {
			taken = false
			_ = safego.Call("engine.event", func() error { panic(v) })
		}
	}()
	if e.stopped.Load() {
		if IsData(ev) {
			e.refusedTotal.With(refusedStopping).Inc()
		}
		return false
	}
	switch ev := ev.(type) {
	case Message, Edit, Revoke, Conversation:
		return e.deliverData(ev)
	case Dropped:
		e.droppedTotal.With(ev.Reason.label()).Inc()
		return true
	case SessionChanged:
		e.note(func(n Notifier) { n.SessionChanged() })
		e.post(e.publish)
		return true
	default:
		e.post(func() { e.handle(ev) })
		return true
	}
}

const (
	refusedOwnerCheck = "owner_check"
	refusedSinkPanic  = "sink"
	refusedStopping   = "stopping"
)

func (e *Engine) deliverData(ev Event) bool {
	e.flight.add()
	defer e.flight.done()
	if e.draining.Load() {
		e.refusedTotal.With(refusedStopping).Inc()
		return false
	}
	if !e.admit.admit() {
		e.refusedTotal.With(refusedOwnerCheck).Inc()
		return false
	}
	ok := false
	if err := safego.Call("engine.sink", func() error {
		ok = e.sink(ev)
		return nil
	}); err != nil {
		ok = false
		e.refusedTotal.With(refusedSinkPanic).Inc()
	}
	if !ok {
		e.post(e.sinkRefused)
	}
	return ok
}

type inflight struct {
	mu   sync.Mutex
	n    int
	idle chan struct{}
}

func (f *inflight) init() {
	f.idle = make(chan struct{})
	close(f.idle)
}

func (f *inflight) add() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.n == 0 {
		f.idle = make(chan struct{})
	}
	f.n++
}

func (f *inflight) done() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.n--
	if f.n == 0 {
		close(f.idle)
	}
}

func (f *inflight) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.n
}

func (f *inflight) wait(ctx context.Context) error {
	f.mu.Lock()
	idle := f.idle
	f.mu.Unlock()
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
