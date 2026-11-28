package app

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/comms-broker/gm-runner/internal/budget"
	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/inbox"
	"github.com/comms-broker/gm-runner/internal/metrics"
	"github.com/comms-broker/gm-runner/internal/rpc"
	"github.com/comms-broker/gm-runner/internal/store"
	"github.com/comms-broker/gm-runner/internal/transport"
	"github.com/comms-broker/gm-runner/internal/transport/publisher"
)

var errFenced = errors.New("app: writes are fenced off after the lease ended")

type fence struct {
	closed atomic.Bool
	ctx    context.Context
	cancel context.CancelFunc
}

func newFence() *fence {
	ctx, cancel := context.WithCancel(context.Background())
	return &fence{ctx: ctx, cancel: cancel}
}

func (f *fence) check() error {
	if f.closed.Load() {
		return errFenced
	}
	return nil
}

func (f *fence) close() {
	f.closed.Store(true)
	f.cancel()
}

type inboxAppender struct {
	store *store.Store
	fence *fence
}

func (a inboxAppender) AppendInbox(ctx context.Context, payload []byte) error {
	if err := a.fence.check(); err != nil {
		return err
	}
	err := a.store.AppendInbox(ctx, payload)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrBacklogFull):
		return errors.Join(inbox.ErrBacklogFull, err)
	case store.Transient(err):
		return errors.Join(inbox.ErrTransient, err)
	}
	return err
}

type directChats struct {
	chats *store.DirectChats
	fence *fence
}

func (d directChats) Last(ctx context.Context, participantID string) (string, error) {
	conversation, _, err := d.chats.Get(ctx, participantID)
	return conversation, err
}

func (d directChats) Swap(ctx context.Context, participantID, conversationID string) (string, bool, error) {
	if err := d.fence.check(); err != nil {
		return "", false, err
	}
	return d.chats.Swap(ctx, participantID, conversationID)
}

type inboxMetrics struct {
	refused *metrics.CounterVec
	log     *slog.Logger
}

func newInboxMetrics(reg *metrics.Registry, log *slog.Logger) inboxMetrics {
	return inboxMetrics{refused: reg.CounterVec("commsbroker_runner_ingest_refused_total", "Events refused and left unacknowledged for redelivery, by reason.", "reason"), log: log}
}

func (m inboxMetrics) Refused(reason string) {
	m.log.Warn("inbox write refused, the event stays unacknowledged", slog.String("event", "inbox_refused"), slog.String("reason", reason))
}

func (m inboxMetrics) Dropped(reason string) { m.refused.With(reason).Inc() }

type engineRef struct {
	e     atomic.Pointer[engine.Engine]
	since time.Time
}

var _ rpc.Engine = (*engineRef)(nil)

func (r *engineRef) Status() rpc.StatusView {
	e := r.e.Load()
	if e == nil {
		return rpc.StatusView{State: engine.StateUnpaired, Since: r.since}
	}
	st := e.Status()
	return rpc.StatusView{State: st.State, Reason: st.Reason, Paired: st.Paired, Identity: st.Identity, Since: st.Since}
}

func (r *engineRef) Pending() int {
	if e := r.e.Load(); e != nil {
		return e.Pending()
	}
	return 0
}

func (r *engineRef) PairQR(ctx context.Context) (string, error) {
	if e := r.e.Load(); e != nil {
		return e.PairQR(ctx)
	}
	return "", engine.ErrNotStarted
}

func (r *engineRef) PairGoogle(ctx context.Context, cookies map[string]string) (string, error) {
	if e := r.e.Load(); e != nil {
		return e.PairGoogle(ctx, cookies)
	}
	return "", engine.ErrNotStarted
}

func (r *engineRef) CancelPair() {
	if e := r.e.Load(); e != nil {
		e.CancelPair()
	}
}

func (r *engineRef) Connect() error {
	if e := r.e.Load(); e != nil {
		return e.Connect()
	}
	return engine.ErrNotStarted
}

func (r *engineRef) Reconnect() error {
	if e := r.e.Load(); e != nil {
		return e.Reconnect()
	}
	return engine.ErrNotStarted
}

func (r *engineRef) Logout(ctx context.Context) error {
	if e := r.e.Load(); e != nil {
		return e.Logout(ctx)
	}
	return engine.ErrNotStarted
}

func (r *engineRef) Send(ctx context.Context, req engine.SendRequest) (engine.Sent, error) {
	if e := r.e.Load(); e != nil {
		return e.Send(ctx, req)
	}
	return engine.Sent{}, engine.ErrNotConnected
}

func (r *engineRef) FetchMedia(ctx context.Context, m engine.Media, limits engine.MediaLimits) (io.ReadCloser, error) {
	if e := r.e.Load(); e != nil {
		return e.FetchMedia(ctx, m, limits)
	}
	return nil, engine.ErrNotConnected
}

type busAdapter struct {
	pub   *publisher.Publisher
	group string
}

type permanentError struct{ error }

func (permanentError) Retryable() bool { return false }

func (e permanentError) Unwrap() error { return e.error }

func (b busAdapter) Put(_ context.Context, source, detailType string, detail []byte) error {
	err := b.pub.Enqueue(b.group, transport.Event{Source: source, DetailType: detailType, Detail: detail})
	if err != nil && (errors.Is(err, publisher.ErrClosed) || transport.IsPermanent(err)) {
		return permanentError{err}
	}
	return err
}

type persistedBudget struct {
	mu    sync.Mutex
	b     *budget.Budget
	save  func(budget.State) error
	onErr func(error)
}

func (p *persistedBudget) Reserve(now time.Time) (bool, time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ok, retryAt := p.b.Reserve(now)
	if ok {
		p.persist()
	}
	return ok, retryAt
}

func (p *persistedBudget) Refund(now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.b.Refund(now) {
		p.persist()
	}
}

func (p *persistedBudget) persist() {
	if err := p.save(p.b.Snapshot()); err != nil {
		p.onErr(err)
	}
}

type budgetRef struct {
	b atomic.Pointer[persistedBudget]
}

func (r *budgetRef) Reserve(now time.Time) (bool, time.Time) {
	if b := r.b.Load(); b != nil {
		return b.Reserve(now)
	}
	return true, time.Time{}
}

func (r *budgetRef) Refund(now time.Time) {
	if b := r.b.Load(); b != nil {
		b.Refund(now)
	}
}
