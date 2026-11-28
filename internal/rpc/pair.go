package rpc

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/safego"
)

type Pairing struct {
	mu     sync.Mutex
	waiter *pairWaiter
}

func NewPairing() *Pairing { return &Pairing{} }

func (p *Pairing) PairingQR(payload string, expiresAt time.Time) {
	if w := p.current(); w != nil && !w.emoji {
		w.offerSecret(payload, expiresAt)
	}
}

func (p *Pairing) PairingEmoji(emoji string, expiresAt time.Time) {
	if w := p.current(); w != nil && w.emoji {
		w.offerSecret(emoji, expiresAt)
	}
}

func (p *Pairing) PairingSucceeded(identity string) {
	if w := p.current(); w != nil {
		w.offerOutcome(pairOutcome{succeeded: true, identity: identity})
	}
}

func (p *Pairing) PairingRejected(reason engine.RejectReason) {
	if w := p.current(); w != nil {
		w.offerOutcome(pairOutcome{reason: PairRejection(reason)})
	}
}

func (p *Pairing) current() *pairWaiter {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.waiter
}

func (p *Pairing) attach(emoji bool) (*pairWaiter, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.waiter != nil {
		return nil, false
	}
	p.waiter = &pairWaiter{emoji: emoji, signal: make(chan struct{}, 1)}
	return p.waiter, true
}

func (p *Pairing) detach(w *pairWaiter) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.waiter == w {
		p.waiter = nil
	}
}

type pairOutcome struct {
	succeeded bool
	identity  string
	reason    runnerv1.PairRejection
}

const maxEarlyNotes = 8

type pairNote struct {
	secret    string
	expiresAt time.Time
	outcome   *pairOutcome
}

type pairWaiter struct {
	emoji  bool
	signal chan struct{}

	mu        sync.Mutex
	armed     bool
	early     []pairNote
	secret    string
	expiresAt time.Time
	fresh     bool
	outcome   *pairOutcome
}

func (w *pairWaiter) note(n pairNote) {
	if len(w.early) == maxEarlyNotes {
		w.early = append(w.early[:0], w.early[1:]...)
	}
	w.early = append(w.early, n)
}

func (w *pairWaiter) offerSecret(secret string, expiresAt time.Time) {
	if secret == "" {
		return
	}
	w.mu.Lock()
	if !w.armed {
		w.note(pairNote{secret: secret, expiresAt: expiresAt})
		w.mu.Unlock()
		return
	}
	w.secret, w.expiresAt, w.fresh = secret, expiresAt, true
	w.mu.Unlock()
	w.wake()
}

func (w *pairWaiter) offerOutcome(o pairOutcome) {
	w.mu.Lock()
	if !w.armed {
		w.note(pairNote{outcome: &o})
		w.mu.Unlock()
		return
	}
	if w.outcome != nil {
		w.mu.Unlock()
		return
	}
	w.outcome = &o
	w.mu.Unlock()
	w.wake()
}

func (w *pairWaiter) wake() {
	select {
	case w.signal <- struct{}{}:
	default:
	}
}

func (w *pairWaiter) arm(first string) time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.armed = true
	var exp time.Time
	current := false
	w.secret, w.fresh = first, false
	for _, n := range w.early {
		switch {
		case w.outcome != nil:
		case n.outcome != nil && (n.outcome.succeeded || current):
			w.outcome = n.outcome
		case n.outcome != nil:
			exp, w.secret, w.fresh = time.Time{}, first, false
		case n.secret == first:
			current = true
			exp, w.secret, w.fresh = n.expiresAt, first, false
		default:
			w.secret, w.expiresAt, w.fresh = n.secret, n.expiresAt, true
		}
	}
	w.early = nil
	return exp
}

func (w *pairWaiter) take() (secret string, expiresAt time.Time, outcome *pairOutcome) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.fresh {
		secret, expiresAt = w.secret, w.expiresAt
		w.fresh = false
	}
	return secret, expiresAt, w.outcome
}

type pairStart struct {
	secret string
	err    error
}

func (s *service) Pair(req *runnerv1.PairRequest, stream grpc.ServerStreamingServer[runnerv1.PairResponse]) error {
	method := req.GetMethod()
	if method != runnerv1.PairMethod_PAIR_METHOD_QR && method != runnerv1.PairMethod_PAIR_METHOD_GOOGLE_ACCOUNT {
		return s.refuse(stream, method, runnerv1.PairRejection_PAIR_REJECTION_UNSUPPORTED_METHOD)
	}
	if s.opts.Engine.Status().Paired {
		return s.refuse(stream, method, runnerv1.PairRejection_PAIR_REJECTION_ALREADY_PAIRED)
	}
	if req.GetExpectedNumber() != s.number {
		return status.Error(codes.FailedPrecondition, "expected_number does not match the account")
	}
	emoji := method == runnerv1.PairMethod_PAIR_METHOD_GOOGLE_ACCOUNT
	if emoji && len(req.GetGoogleCookies()) == 0 {
		return status.Error(codes.InvalidArgument, "google_cookies are required with PAIR_METHOD_GOOGLE_ACCOUNT")
	}
	w, ok := s.opts.Pairing.attach(emoji)
	if !ok {
		return s.refuse(stream, method, runnerv1.PairRejection_PAIR_REJECTION_IN_PROGRESS)
	}
	defer s.opts.Pairing.detach(w)
	return s.pair(stream, method, w, req.GetGoogleCookies())
}

func (s *service) pair(stream grpc.ServerStreamingServer[runnerv1.PairResponse], method runnerv1.PairMethod, w *pairWaiter, cookies map[string]string) error {
	ctx := stream.Context()
	started := make(chan pairStart, 1)
	safego.Go("rpc.pair", func() {
		var r pairStart
		r.err = safego.Call("rpc.pair", func() error {
			var err error
			if w.emoji {
				r.secret, err = s.opts.Engine.PairGoogle(ctx, cookies)
			} else {
				r.secret, err = s.opts.Engine.PairQR(ctx)
			}
			return err
		})
		started <- r
	})
	timeout := time.NewTimer(s.opts.PairTimeout)
	defer timeout.Stop()
	armed := false
	last := ""
	for {
		select {
		case <-ctx.Done():
			s.opts.Engine.CancelPair()
			s.logPair(method, "stream_closed")
			return status.FromContextError(ctx.Err()).Err()
		case <-s.stopping.Done():
			s.opts.Engine.CancelPair()
			return s.finish(stream, method, pairOutcome{reason: runnerv1.PairRejection_PAIR_REJECTION_CANCELLED})
		case <-timeout.C:
			if st := s.opts.Engine.Status(); st.Paired {
				return s.finish(stream, method, pairOutcome{succeeded: true, identity: st.Identity})
			}
			s.opts.Engine.CancelPair()
			return s.finish(stream, method, pairOutcome{reason: runnerv1.PairRejection_PAIR_REJECTION_TIMEOUT})
		case r := <-started:
			if r.err != nil || r.secret == "" {
				return s.startFailed(stream, method, r.err)
			}
			armed = true
			last = r.secret
			if err := s.issue(stream, w.emoji, r.secret, w.arm(r.secret)); err != nil {
				s.opts.Engine.CancelPair()
				return err
			}
			if err := s.drain(stream, method, w, &last); err != nil || w.done() {
				return err
			}
		case <-w.signal:
			if !armed {
				continue
			}
			if err := s.drain(stream, method, w, &last); err != nil || w.done() {
				return err
			}
		}
	}
}

func (w *pairWaiter) done() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.outcome != nil
}

func (s *service) drain(stream grpc.ServerStreamingServer[runnerv1.PairResponse], method runnerv1.PairMethod, w *pairWaiter, last *string) error {
	secret, exp, outcome := w.take()
	if secret != "" && secret != *last {
		*last = secret
		if err := s.issue(stream, w.emoji, secret, exp); err != nil {
			s.opts.Engine.CancelPair()
			return err
		}
	}
	if outcome != nil {
		return s.finish(stream, method, *outcome)
	}
	return nil
}

func (s *service) issue(stream grpc.ServerStreamingServer[runnerv1.PairResponse], emoji bool, secret string, expiresAt time.Time) error {
	if expiresAt.IsZero() {
		lifetime := s.opts.QRLifetime
		if emoji {
			lifetime = s.opts.EmojiLifetime
		}
		expiresAt = s.opts.Now().Add(lifetime)
	}
	exp := timestamppb.New(expiresAt)
	resp := &runnerv1.PairResponse{}
	if emoji {
		resp.Event = &runnerv1.PairResponse_Confirmation{Confirmation: &runnerv1.PairingConfirmation{Emoji: secret, ExpiresAt: exp}}
	} else {
		resp.Event = &runnerv1.PairResponse_Qr{Qr: &runnerv1.PairingQR{Payload: secret, ExpiresAt: exp}}
	}
	if err := stream.Send(resp); err != nil {
		return status.Error(codes.Unavailable, "the pairing stream broke")
	}
	if o := s.opts.Observer; o != nil {
		o.PairingIssued(expiresAt)
	}
	return nil
}

func (s *service) startFailed(stream grpc.ServerStreamingServer[runnerv1.PairResponse], method runnerv1.PairMethod, err error) error {
	switch {
	case errors.Is(err, engine.ErrAlreadyPaired):
		return s.refuse(stream, method, runnerv1.PairRejection_PAIR_REJECTION_ALREADY_PAIRED)
	case errors.Is(err, engine.ErrInvalidCookies):
		return status.Error(codes.InvalidArgument, "google_cookies are invalid")
	case errors.Is(err, engine.ErrPairingInProgress):
		return s.refuse(stream, method, runnerv1.PairRejection_PAIR_REJECTION_IN_PROGRESS)
	case errors.Is(err, engine.ErrPairRateLimited):
		return status.Error(codes.ResourceExhausted, "too many pairing attempts in the last hour")
	case errors.Is(err, engine.ErrPairingNotAllowed):
		return status.Error(codes.FailedPrecondition, "pairing is allowed only while unpaired")
	case errors.Is(err, engine.ErrStopped), errors.Is(err, engine.ErrNotStarted):
		return status.Error(codes.Unavailable, "the engine is not running")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		if ctxErr := stream.Context().Err(); ctxErr != nil {
			s.opts.Engine.CancelPair()
			return status.FromContextError(ctxErr).Err()
		}
	}
	return s.finish(stream, method, pairOutcome{reason: runnerv1.PairRejection_PAIR_REJECTION_ENGINE_ERROR})
}

func (s *service) refuse(stream grpc.ServerStreamingServer[runnerv1.PairResponse], method runnerv1.PairMethod, reason runnerv1.PairRejection) error {
	if o := s.opts.Observer; o != nil {
		o.PairingRefused(reason)
	}
	return s.finish(stream, method, pairOutcome{reason: reason})
}

func (s *service) finish(stream grpc.ServerStreamingServer[runnerv1.PairResponse], method runnerv1.PairMethod, o pairOutcome) error {
	resp := &runnerv1.PairResponse{}
	result := "succeeded"
	if o.succeeded {
		resp.Event = &runnerv1.PairResponse_Succeeded{Succeeded: &runnerv1.PairingSucceeded{Identity: o.identity}}
	} else {
		resp.Event = &runnerv1.PairResponse_Rejected{Rejected: &runnerv1.PairingRejected{Reason: o.reason}}
		result = o.reason.String()
	}
	s.logPair(method, result)
	if err := stream.Send(resp); err != nil {
		return status.Error(codes.Unavailable, "the pairing stream broke")
	}
	return nil
}

func (s *service) logPair(method runnerv1.PairMethod, result string) {
	s.opts.Logger.Info("pairing stream ended", slog.String("event", "pair_stream"), slog.String("method", method.String()), slog.String("result", result))
}
