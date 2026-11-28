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
	ReasonShutdown         Reason = "shutdown"
)

type Status struct {
	State  State
	Reason Reason
	Paired bool
}

const (
	MaxRecentStarts  = 5
	PairAttempts     = 3
	PairWindow       = time.Hour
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
	client    Client
	owner     string
	notify    Notifier
	sink      func(Event) bool
	log       *slog.Logger
	clock     Clock
	jitter    func(time.Duration) time.Duration
	paired    *metrics.Gauge
	connected *metrics.Gauge

	inbox     *queue
	notes     *queue
	actorDone chan struct{}
	notesDone chan struct{}
	stopOnce  sync.Once

	snap    atomic.Pointer[Status]
	started atomic.Bool
	stopped atomic.Bool
	deliver atomic.Bool
	sending atomic.Bool

	sv supervisor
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
		paired:    o.Metrics.Gauge("commsbroker_paired", "1 while a Google Messages session is paired, 0 otherwise."),
		connected: o.Metrics.Gauge("commsbroker_connected", "1 while the engine is connected to Google Messages, 0 otherwise."),
		inbox:     newQueue(), notes: newQueue(), actorDone: make(chan struct{}), notesDone: make(chan struct{}),
	}
	e.sv.state = StateUnpaired
	e.snap.Store(&Status{State: StateUnpaired})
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
	return e.pair(ctx, func(pctx context.Context, epoch uint64) (string, error) {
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
	return e.pair(ctx, func(pctx context.Context, epoch uint64) (string, error) {
		return e.client.PairGoogle(pctx, epoch, jar)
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

func (e *Engine) pair(ctx context.Context, start func(context.Context, uint64) (string, error), emoji bool) (string, error) {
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
		code string
		err  error
	}
	done := make(chan result, 1)
	safego.Go("engine.pair", func() {
		var r result
		r.err = safego.Call("engine.pair", func() error {
			var err error
			r.code, err = start(pctx, epoch)
			return err
		})
		done <- r
	})
	select {
	case r := <-done:
		if r.err != nil || r.code == "" {
			e.post(func() { e.endPairing(epoch, RejectFailed) })
			e.log.Warn("pairing failed", slog.String("event", "pair_failed"), slog.String("error_type", fmt.Sprintf("%T", r.err)))
			return "", ErrPairFailed
		}
		if emoji {
			e.post(func() {
				if e.sv.pairing != nil && e.sv.pairing.epoch == epoch {
					e.note(func(n Notifier) { n.PairingEmoji(r.code) })
				}
			})
		}
		return r.code, nil
	case <-ctx.Done():
		e.post(func() { e.endPairing(epoch, RejectAborted) })
		return "", ctx.Err()
	}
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

func NewSendID() string {
	var b [16]byte
	fillRandom(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	const hex = "0123456789abcdef"
	out := make([]byte, 0, 36)
	for i, c := range b {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out = append(out, '-')
		}
		out = append(out, hex[c>>4], hex[c&0x0f])
	}
	return string(out)
}

func validSend(req SendRequest) bool {
	switch {
	case req.ID == "" || len(req.ID) > maxSendIDLen || !printableASCII(req.ID):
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
	return st.State == StateConnected && st.Paired && e.deliver.Load() && !e.stopped.Load()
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
	if e.stopped.Load() || !e.Status().Paired || !e.deliver.Load() {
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
		return false
	}
	switch ev := ev.(type) {
	case Message, Edit, Revoke, Conversation:
		return e.deliverData(ev)
	case SessionChanged:
		e.note(func(n Notifier) { n.SessionChanged() })
		e.post(e.publish)
		return true
	default:
		e.post(func() { e.handle(ev) })
		return true
	}
}

func (e *Engine) deliverData(ev Event) bool {
	if !e.deliver.Load() {
		e.post(e.refusedWhilePending)
		return false
	}
	ok := false
	if err := safego.Call("engine.sink", func() error {
		ok = e.sink(ev)
		return nil
	}); err != nil {
		ok = false
	}
	if !ok {
		e.post(e.sinkRefused)
	}
	return ok
}
