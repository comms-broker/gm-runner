package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/comms-broker/gm-runner/internal/safego"
)

type connPhase uint8

const (
	connNone connPhase = iota
	connDialing
	connUp
)

type ownerCheck uint8

const (
	ownerNone ownerCheck = iota
	ownerPending
	ownerVerified
	ownerFailed
)

type pairingAttempt struct {
	epoch     uint64
	deadline  time.Time
	cancel    context.CancelFunc
	stopTimer func()
}

type supervisor struct {
	base     context.Context
	stopBase context.CancelFunc
	unsub    func()
	stopped  bool

	state  State
	reason Reason
	since  time.Time
	epoch  uint64

	connEpoch  uint64
	phase      connPhase
	dialCancel context.CancelFunc
	upSince    time.Time
	phoneDown  bool

	failures   int
	retryToken uint64
	retryStop  func()

	owner      ownerCheck
	ownerToken uint64
	ownerStop  func()
	ownerLeft  time.Duration
	ownerArmed time.Time
	justPaired bool

	budget        bool
	pairing       *pairingAttempt
	loggingOut    bool
	logoutWaiters []chan error
}

func (e *Engine) after(d time.Duration, fn func()) func() {
	stop := make(chan struct{})
	fired := e.clock.After(d)
	safego.Go("engine.timer", func() {
		select {
		case <-fired:
			e.post(fn)
		case <-stop:
		}
	})
	closed := false
	return func() {
		if !closed {
			closed = true
			close(stop)
		}
	}
}

func (e *Engine) begin(base context.Context, stopBase context.CancelFunc, unsub func(), recentStarts int) bool {
	s := &e.sv
	if s.stopped {
		return false
	}
	s.base, s.stopBase, s.unsub = base, stopBase, unsub
	paired := e.clientPaired()
	if paired && slices.Contains(e.clientNumbers(), e.owner) {
		e.verifyOwner()
	}
	before := [2]string{string(s.state), string(s.reason)}
	switch {
	case recentStarts > MaxRecentStarts:
		s.budget = true
		e.setState(StateDisconnected, ReasonRestartBudget)
	case !paired:
		e.setState(StateUnpaired, ReasonNone)
	default:
		e.dial()
	}
	if before == [2]string{string(s.state), string(s.reason)} {
		st := e.publish0()
		e.note(func(n Notifier) { n.StateChanged(st) })
	}
	return true
}

func (e *Engine) shutdown() {
	s := &e.sv
	if s.stopped {
		return
	}
	s.stopped = true
	e.cancelRetry()
	e.cancelOwnerTimer()
	if s.pairing != nil {
		s.pairing.stopTimer()
		s.pairing.cancel()
		s.pairing = nil
	}
	e.teardown()
	if s.unsub != nil {
		s.unsub()
	}
	if s.stopBase != nil {
		s.stopBase()
	}
	e.admit.close()
	e.releaseLogoutWaiters(ErrStopped)
	e.setState(StateDisconnected, reasonShutdown)
}

func (e *Engine) setState(state State, reason Reason) {
	s := &e.sv
	changed := s.state != state || s.reason != reason
	s.state, s.reason = state, reason
	if changed {
		s.since = e.clock.Now()
	}
	st := e.publish0()
	if !changed {
		return
	}
	e.log.Info("engine state changed", slog.String("event", "engine_state"), slog.String("state", string(state)), slog.String("reason", string(reason)))
	e.note(func(n Notifier) { n.StateChanged(st) })
}

func (e *Engine) publish() { e.publish0() }

func (e *Engine) publish0() Status {
	s := &e.sv
	st := Status{State: s.state, Reason: s.reason, Paired: e.clientPaired(), Since: s.since}
	if st.Reason == reasonShutdown {
		st.Reason = ReasonNone
	}
	if st.Paired && s.owner == ownerVerified {
		st.Identity = e.owner
	}
	e.snap.Store(&st)
	e.paired.Set(gauge(st.Paired))
	e.connected.Set(gauge(st.State == StateConnected))
	if label := [2]string{string(st.State), string(st.Reason)}; label != e.stateLabel {
		if e.stateLabel[0] != "" {
			e.stateGauge.With(e.stateLabel[0], e.stateLabel[1]).Set(0)
		}
		e.stateGauge.With(label[0], label[1]).Set(1)
		e.stateLabel = label
	}
	return st
}

func (e *Engine) clientPaired() bool {
	paired := false
	_ = safego.Call("engine.client", func() error {
		paired = e.client.Paired()
		return nil
	})
	return paired
}

func (e *Engine) clientNumbers() []string {
	var numbers []string
	_ = safego.Call("engine.client", func() error {
		numbers = e.client.Numbers()
		return nil
	})
	return numbers
}

func gauge(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func (e *Engine) backoff(failures int) time.Duration {
	d := ReconnectBase
	for i := 1; i < failures && d < ReconnectCap; i++ {
		d *= 2
	}
	d = min(d, ReconnectCap)
	half := d / 2
	return half + min(max(e.jitter(d-half), 0), d-half)
}

func (e *Engine) teardown() {
	s := &e.sv
	if s.phase == connNone {
		return
	}
	if s.dialCancel != nil {
		s.dialCancel()
		s.dialCancel = nil
	}
	s.phase, s.connEpoch, s.phoneDown = connNone, 0, false
	e.ownerClock()
	_ = safego.Call("engine.client", func() error {
		e.client.Disconnect()
		return nil
	})
}

func (e *Engine) cancelRetry() {
	s := &e.sv
	s.retryToken++
	if s.retryStop != nil {
		s.retryStop()
		s.retryStop = nil
	}
}

func (e *Engine) cancelOwnerTimer() {
	s := &e.sv
	s.ownerToken++
	if s.ownerStop != nil {
		s.ownerStop()
		s.ownerStop = nil
	}
}

func (e *Engine) ownerPending() {
	s := &e.sv
	e.cancelOwnerTimer()
	s.owner, s.ownerLeft = ownerPending, OwnerCheckWindow
}

func (e *Engine) ownerClock() {
	s := &e.sv
	run := s.owner == ownerPending && s.phase == connUp && !s.phoneDown && !s.stopped
	switch {
	case run && s.ownerStop == nil:
		s.ownerToken++
		token := s.ownerToken
		s.ownerArmed = e.clock.Now()
		s.ownerStop = e.after(max(s.ownerLeft, 0), func() {
			if s.ownerToken == token && s.owner == ownerPending && !s.stopped {
				s.ownerStop = nil
				e.log.Warn("the owner number was not seen in time", slog.String("event", "owner_unknown"))
				e.rejectOwner(RejectOwnerMismatch)
			}
		})
	case !run && s.ownerStop != nil:
		s.ownerLeft -= e.clock.Now().Sub(s.ownerArmed)
		e.cancelOwnerTimer()
	}
}

func (e *Engine) dial() {
	s := &e.sv
	if s.stopped {
		return
	}
	e.cancelRetry()
	e.teardown()
	if !e.clientPaired() {
		e.admit.close()
		e.setState(StateUnpaired, ReasonNone)
		return
	}
	switch {
	case slices.Contains(e.clientNumbers(), e.owner):
		if s.owner != ownerVerified {
			e.verifyOwner()
		}
	case s.owner != ownerPending:
		e.ownerPending()
		e.admit.close()
	}
	e.admit.forget()
	s.epoch++
	epoch := s.epoch
	ctx, cancel := context.WithCancel(s.base)
	s.connEpoch, s.phase, s.dialCancel = epoch, connDialing, cancel
	e.attempts.Inc()
	e.setState(StateConnecting, ReasonNone)
	safego.Go("engine.dial", func() {
		err := safego.Call("engine.connect", func() error { return e.client.Connect(ctx, epoch) })
		e.post(func() { e.dialed(epoch, err) })
	})
}

func (e *Engine) verifyOwner() {
	s := &e.sv
	was := s.owner
	s.owner = ownerVerified
	e.cancelOwnerTimer()
	refused := e.admit.openUp()
	if s.justPaired {
		s.justPaired = false
		identity := e.owner
		e.note(func(n Notifier) { n.PairingSucceeded(identity) })
	}
	if was == ownerPending && refused && s.phase != connNone {
		e.dial()
	}
}

func (e *Engine) dialed(epoch uint64, err error) {
	s := &e.sv
	if s.stopped || s.connEpoch != epoch || s.phase != connDialing {
		return
	}
	if err == nil {
		e.up()
		return
	}
	s.dialCancel()
	s.dialCancel = nil
	s.phase, s.connEpoch = connNone, 0
	e.log.Warn("connecting to Google Messages failed", slog.String("event", "connect_failed"), slog.Int("failures", s.failures+1), slog.String("error_type", fmt.Sprintf("%T", err)))
	switch {
	case errors.Is(err, ErrLoggedOut):
		e.loggedOut()
	case errors.Is(err, ErrConnectRejected):
		e.permanent(ReasonConnectFailure)
	case errors.Is(err, ErrClientOutdated):
		e.permanent(ReasonOutdated)
	default:
		s.failures++
		e.scheduleRetry()
	}
}

func (e *Engine) up() {
	s := &e.sv
	s.phase, s.upSince = connUp, e.clock.Now()
	e.settle()
}

func (e *Engine) settle() {
	s := &e.sv
	e.ownerClock()
	switch {
	case s.phase != connUp || s.owner != ownerVerified:
		e.setState(StateConnecting, ReasonNone)
	case s.phoneDown:
		e.setState(StateDisconnected, ReasonPhoneUnreachable)
	default:
		e.setState(StateConnected, ReasonNone)
	}
}

func (e *Engine) scheduleRetry() {
	s := &e.sv
	e.cancelRetry()
	delay := e.backoff(s.failures)
	token := s.retryToken
	e.setState(StateConnecting, ReasonNone)
	s.retryStop = e.after(delay, func() {
		if s.retryToken == token && !s.stopped && s.phase == connNone && s.state == StateConnecting {
			s.retryStop = nil
			e.dial()
		}
	})
}

func (e *Engine) dropped() {
	s := &e.sv
	if s.phase == connUp && e.clock.Now().Sub(s.upSince) >= StableAfter {
		s.failures = 0
	}
	s.failures++
	e.teardown()
	e.scheduleRetry()
}

func (e *Engine) permanent(reason Reason) {
	e.cancelRetry()
	e.teardown()
	e.setState(StateDisconnected, reason)
}

func (e *Engine) loggedOut() {
	s := &e.sv
	e.cancelRetry()
	e.cancelOwnerTimer()
	e.teardown()
	s.owner, s.failures, s.justPaired = ownerNone, 0, false
	e.admit.close()
	_ = safego.Call("engine.client", func() error {
		e.client.Wipe()
		return nil
	})
	e.setState(StateDisconnected, ReasonLoggedOut)
}

func (e *Engine) rejectOwner(reason RejectReason) {
	s := &e.sv
	e.cancelRetry()
	e.cancelOwnerTimer()
	e.teardown()
	s.owner, s.justPaired, s.failures = ownerFailed, false, 0
	e.admit.close()
	e.log.Warn("pairing rejected", slog.String("event", "pair_rejected"), slog.String("reason", string(reason)))
	e.note(func(n Notifier) { n.PairingRejected(reason) })
	e.setState(StateDisconnected, ReasonOwnerMismatch)
	e.startLogout()
}

func (e *Engine) detach() func(context.Context) error {
	var unpair func(context.Context) error
	_ = safego.Call("engine.client", func() error {
		unpair = e.client.Detach()
		return nil
	})
	return unpair
}

func (e *Engine) startLogout() {
	s := &e.sv
	if s.loggingOut || s.stopped {
		return
	}
	s.loggingOut = true
	e.retryUnpair(e.client.Logout, e.logoutDone)
}

func (e *Engine) retryUnpair(unpair func(context.Context) error, done func()) {
	ctx := e.sv.base
	safego.Go("engine.logout", func() {
		for attempt := 1; ; attempt++ {
			err := safego.Call("engine.logout", func() error {
				call, cancel := context.WithTimeout(ctx, LogoutTimeout)
				defer cancel()
				return unpair(call)
			})
			if err == nil {
				e.post(done)
				return
			}
			if ctx.Err() != nil {
				return
			}
			e.log.Warn("logout failed", slog.String("event", "logout_failed"), slog.Int("attempt", attempt), slog.String("error_type", fmt.Sprintf("%T", err)))
			e.note(func(n Notifier) { n.LogoutFailed(attempt) })
			if sleep(ctx, e.clock, e.backoff(attempt)) != nil {
				return
			}
		}
	})
}

func (e *Engine) logoutDone() {
	s := &e.sv
	s.loggingOut = false
	if s.stopped {
		return
	}
	_ = safego.Call("engine.client", func() error {
		e.client.Wipe()
		return nil
	})
	s.owner, s.failures = ownerNone, 0
	e.setState(StateUnpaired, ReasonNone)
	e.releaseLogoutWaiters(nil)
}

func (e *Engine) releaseLogoutWaiters(err error) {
	s := &e.sv
	for _, w := range s.logoutWaiters {
		w <- err
	}
	s.logoutWaiters = nil
}

func (e *Engine) releaseLogoutWaiter(done chan error) {
	s := &e.sv
	if i := slices.Index(s.logoutWaiters, done); i >= 0 {
		s.logoutWaiters = slices.Delete(s.logoutWaiters, i, i+1)
		done <- nil
	}
}

func (e *Engine) logout() (<-chan error, error) {
	s := &e.sv
	if s.stopped {
		return nil, ErrStopped
	}
	e.cancelPairing()
	done := make(chan error, 1)
	if s.loggingOut {
		s.logoutWaiters = append(s.logoutWaiters, done)
		return done, nil
	}
	e.cancelRetry()
	e.cancelOwnerTimer()
	e.teardown()
	s.justPaired, s.budget = false, false
	e.admit.close()
	if !e.clientPaired() {
		s.owner, s.failures = ownerNone, 0
		e.setState(StateUnpaired, ReasonNone)
		return nil, nil
	}
	s.logoutWaiters = append(s.logoutWaiters, done)
	e.log.Info("logging out", slog.String("event", "logout_started"))
	if unpair := e.detach(); unpair != nil {
		s.owner, s.failures = ownerNone, 0
		e.retryUnpair(unpair, func() { e.releaseLogoutWaiter(done) })
	} else {
		e.startLogout()
	}
	e.setState(StateUnpaired, ReasonNone)
	return done, nil
}

func (e *Engine) connect() error {
	s := &e.sv
	switch {
	case s.stopped:
		return ErrStopped
	case s.loggingOut || s.owner == ownerFailed:
		return ErrOwnerMismatch
	case !e.clientPaired():
		return ErrNotPaired
	case s.state == StateConnecting, s.state == StateConnected, s.phase != connNone:
		return nil
	}
	return e.reconnect()
}

func (e *Engine) handle(ev Event) {
	s := &e.sv
	if s.stopped {
		return
	}
	switch ev := ev.(type) {
	case Connected:
		if ev.Epoch == s.connEpoch && s.phase == connDialing {
			e.up()
		}
	case Disconnected:
		if ev.Epoch == s.connEpoch && s.phase != connNone {
			e.dropped()
		}
	case PhoneUnreachable:
		if ev.Epoch == s.connEpoch && s.phase != connNone {
			s.phoneDown = true
			e.settle()
		}
	case PhoneReachable:
		if ev.Epoch == s.connEpoch && s.phase != connNone {
			s.phoneDown = false
			e.settle()
		}
	case LoggedOut:
		if ev.Epoch == s.connEpoch && s.phase != connNone {
			e.loggedOut()
		}
	case Replaced:
		e.permanentFor(ev.Epoch, ReasonReplaced)
	case Outdated:
		e.permanentFor(ev.Epoch, ReasonOutdated)
	case ConnectFailure:
		e.permanentFor(ev.Epoch, ReasonConnectFailure)
	case SelfNumbers:
		if ev.Epoch == s.connEpoch && s.phase != connNone {
			e.learned(ev.Numbers, ev.Complete)
		}
	case Paired:
		e.paired0(ev)
	case PairingQR:
		if ev.Payload != "" {
			payload, expires := ev.Payload, ev.ExpiresAt
			e.issued(ev.Epoch, func(n Notifier, deadline time.Time) { n.PairingQR(payload, earliest(expires, deadline)) })
		}
	case PairingEmoji:
		if ev.Emoji != "" {
			emoji := ev.Emoji
			e.issued(ev.Epoch, func(n Notifier, deadline time.Time) { n.PairingEmoji(emoji, deadline) })
		}
	case PairingFailed:
		reason := ev.Reason
		if !reason.valid() {
			reason = RejectEngineError
		}
		e.endPairing(ev.Epoch, reason)
	}
}

func (e *Engine) issued(epoch uint64, fn func(Notifier, time.Time)) {
	p := e.sv.pairing
	if p == nil || p.epoch != epoch {
		return
	}
	deadline := p.deadline
	e.note(func(n Notifier) { fn(n, deadline) })
}

func (e *Engine) cancelPairing() {
	s := &e.sv
	if s.pairing == nil {
		return
	}
	e.endPairing(s.pairing.epoch, RejectCancelled)
	if !s.stopped && !e.clientPaired() && s.state == StateDisconnected && s.reason == ReasonLoggedOut && !s.loggingOut {
		e.setState(StateUnpaired, ReasonNone)
	}
}

func (e *Engine) permanentFor(epoch uint64, reason Reason) {
	s := &e.sv
	if epoch == s.connEpoch && s.phase != connNone {
		e.permanent(reason)
	}
}

func (e *Engine) learned(numbers []string, complete bool) {
	s := &e.sv
	switch {
	case slices.Contains(numbers, e.owner):
		if s.owner == ownerPending {
			e.verifyOwner()
			e.settle()
		}
	case complete && (s.owner == ownerPending || s.owner == ownerVerified):
		e.rejectOwner(RejectOwnerMismatch)
	}
}

func (e *Engine) sinkRefused() {
	s := &e.sv
	if s.stopped || s.phase == connNone {
		return
	}
	e.log.Warn("delivery refused, reconnecting for redelivery", slog.String("event", "delivery_refused"))
	e.dropped()
}

func (e *Engine) pairable() error {
	s := &e.sv
	switch {
	case s.stopped:
		return ErrStopped
	case e.clientPaired():
		return ErrAlreadyPaired
	case s.loggingOut:
		return ErrPairingNotAllowed
	case s.state == StateUnpaired, s.state == StateDisconnected && s.reason == ReasonLoggedOut:
	default:
		return ErrPairingNotAllowed
	}
	if s.pairing != nil {
		return ErrPairingInProgress
	}
	return nil
}

func (e *Engine) beginPairing() (context.Context, uint64, error) {
	s := &e.sv
	if err := e.pairable(); err != nil {
		return nil, 0, err
	}
	s.epoch++
	epoch := s.epoch
	ctx, cancel := context.WithCancel(s.base)
	p := &pairingAttempt{epoch: epoch, deadline: e.clock.Now().Add(PairTimeout), cancel: cancel}
	p.stopTimer = e.after(PairTimeout, func() { e.endPairing(epoch, RejectTimeout) })
	s.pairing = p
	e.log.Info("pairing started", slog.String("event", "pairing_started"))
	return ctx, epoch, nil
}

func (e *Engine) endPairing(epoch uint64, reason RejectReason) {
	s := &e.sv
	p := s.pairing
	if p == nil || p.epoch != epoch {
		return
	}
	p.stopTimer()
	p.cancel()
	s.pairing = nil
	if s.stopped {
		return
	}
	e.log.Warn("pairing ended without success", slog.String("event", "pair_rejected"), slog.String("reason", string(reason)))
	e.note(func(n Notifier) { n.PairingRejected(reason) })
}

func (e *Engine) paired0(ev Paired) {
	s := &e.sv
	p := s.pairing
	if p == nil || p.epoch != ev.Epoch {
		if !s.stopped && !s.loggingOut && s.owner == ownerNone && e.clientPaired() && (s.state == StateUnpaired || s.reason == ReasonLoggedOut) {
			e.log.Warn("a pairing completed after it ended", slog.String("event", "pair_superseded"))
			e.setState(StateDisconnected, ReasonLoggedOut)
			s.owner = ownerFailed
			e.startLogout()
		}
		return
	}
	p.stopTimer()
	p.cancel()
	s.pairing = nil
	s.failures, s.budget = 0, false
	s.justPaired = true
	if slices.Contains(ev.Numbers, e.owner) || slices.Contains(e.clientNumbers(), e.owner) {
		e.verifyOwner()
	} else {
		e.ownerPending()
		e.admit.close()
	}
	e.dial()
}

func (e *Engine) reconnect() error {
	s := &e.sv
	switch {
	case s.stopped:
		return ErrStopped
	case s.loggingOut || s.owner == ownerFailed:
		return ErrOwnerMismatch
	}
	paired := e.clientPaired()
	if s.budget && !paired {
		s.budget = false
		e.setState(StateUnpaired, ReasonNone)
		return nil
	}
	switch {
	case !paired:
		return ErrNotPaired
	case s.state == StateConnected:
		return ErrAlreadyConnected
	}
	s.budget, s.failures = false, 0
	e.dial()
	return nil
}
