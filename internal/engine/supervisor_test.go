package engine_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/engine/enginetest"
)

const other = "+15550100099"

func chat(t *testing.T, id string) engine.ChatID {
	t.Helper()
	c, err := engine.NewChatID(id)
	if err != nil {
		t.Fatalf("NewChatID: %v", err)
	}
	return c
}

func TestNewValidatesOptions(t *testing.T) {
	if _, err := engine.New(engine.Options{Owner: owner}); err == nil {
		t.Fatal("New accepted a missing client")
	}
	if _, err := engine.New(engine.Options{Client: newMock(false), Owner: "5550100010"}); !errors.Is(err, engine.ErrInvalidOwner) {
		t.Fatalf("New with a national number = %v, want ErrInvalidOwner", err)
	}
	e, err := engine.New(engine.Options{Client: newMock(false), Owner: " +1 555 010 0010 "})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer e.Stop()
	if e.Owner() != owner {
		t.Fatalf("Owner = %q, want %q", e.Owner(), owner)
	}
}

func TestWithoutSessionNoConnectionIsMade(t *testing.T) {
	h := newHarness(t, newMock(false))
	h.start(0)
	h.wait(engine.StateUnpaired, "", false)
	h.c.noConnect(t)
	if err := h.e.Reconnect(); !errors.Is(err, engine.ErrNotPaired) {
		t.Fatalf("Reconnect = %v, want ErrNotPaired", err)
	}
	h.clock.Advance(time.Hour)
	h.c.noConnect(t)
}

func TestStartNotifiesTheStateOnceWhenItDoesNotChange(t *testing.T) {
	h := newHarness(t, newMock(false))
	h.start(0)
	h.wait(engine.StateUnpaired, "", false)
	enginetest.Eventually(t, func() bool { return len(h.notes.States()) == 1 }, "one state notification")
	h.clock.Advance(time.Minute)
	time.Sleep(20 * time.Millisecond)
	if states := h.notes.States(); len(states) != 1 || states[0].State != engine.StateUnpaired || states[0].Paired {
		t.Fatalf("state notifications = %+v", states)
	}
}

func TestStartIsOnce(t *testing.T) {
	h := newHarness(t, newMock(false))
	h.start(0)
	if err := h.e.Start(context.Background(), 0); !errors.Is(err, engine.ErrAlreadyStarted) {
		t.Fatalf("second Start = %v, want ErrAlreadyStarted", err)
	}
	if err := h.e.Reconnect(); !errors.Is(err, engine.ErrNotPaired) {
		t.Fatalf("Reconnect = %v", err)
	}
}

func TestCallsBeforeStart(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	if _, err := h.e.PairQR(context.Background()); !errors.Is(err, engine.ErrNotStarted) {
		t.Fatalf("PairQR before Start = %v", err)
	}
	if err := h.e.Reconnect(); !errors.Is(err, engine.ErrNotStarted) {
		t.Fatalf("Reconnect before Start = %v", err)
	}
}

func TestStoredSessionConnects(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	call := h.connected()
	if call.epoch == 0 {
		t.Fatal("Connect got a zero epoch")
	}
	enginetest.Eventually(t, func() bool { return len(h.notes.States()) == 2 }, "two state notifications")
	states := h.notes.States()
	if len(states) != 2 || states[0].State != engine.StateConnecting || states[1].State != engine.StateConnected {
		t.Fatalf("state notifications = %+v", states)
	}
	if err := h.e.Reconnect(); !errors.Is(err, engine.ErrAlreadyConnected) {
		t.Fatalf("Reconnect while connected = %v", err)
	}
}

func TestStartContextCancellationStops(t *testing.T) {
	h := newHarness(t, newMock(false))
	ctx, cancel := context.WithCancel(context.Background())
	if err := h.e.Start(ctx, 0); err != nil {
		t.Fatalf("Start: %v", err)
	}
	cancel()
	h.wait(engine.StateDisconnected, engine.ReasonNone, false)
}

func TestRestartBudget(t *testing.T) {
	t.Run("paired", func(t *testing.T) {
		h := newHarness(t, newMock(true, owner))
		h.start(engine.MaxRecentStarts + 1)
		h.wait(engine.StateDisconnected, engine.ReasonRestartBudget, true)
		if st := h.e.Status(); st.Identity != owner {
			t.Fatalf("identity of a stored session with the owner's number = %q", st.Identity)
		}
		h.c.noConnect(t)
		h.clock.Advance(time.Hour)
		h.c.noConnect(t)
		if err := h.e.Reconnect(); err != nil {
			t.Fatalf("Reconnect: %v", err)
		}
		h.connected()
	})
	t.Run("within budget", func(t *testing.T) {
		h := newHarness(t, newMock(true, owner))
		h.start(engine.MaxRecentStarts)
		h.connected()
	})
	t.Run("unpaired", func(t *testing.T) {
		h := newHarness(t, newMock(false))
		h.start(engine.MaxRecentStarts + 1)
		h.wait(engine.StateDisconnected, engine.ReasonRestartBudget, false)
		if _, err := h.e.PairQR(context.Background()); !errors.Is(err, engine.ErrPairingNotAllowed) {
			t.Fatalf("PairQR in restart budget = %v", err)
		}
		if err := h.e.Reconnect(); err != nil {
			t.Fatalf("Reconnect: %v", err)
		}
		h.wait(engine.StateUnpaired, "", false)
		h.c.noConnect(t)
	})
	t.Run("stored numbers without the owner wait like any session", func(t *testing.T) {
		h := newHarness(t, newMock(true, other))
		h.start(engine.MaxRecentStarts + 10)
		h.wait(engine.StateDisconnected, engine.ReasonRestartBudget, true)
		if st := h.e.Status(); st.Identity != "" {
			t.Fatalf("an unverified stored session reported identity %q", st.Identity)
		}
		h.c.noConnect(t)
		if _, _, logouts := h.c.counts(); logouts != 0 {
			t.Fatalf("logouts = %d, want 0", logouts)
		}
	})
}

func pairQR(t *testing.T, h *harness) uint64 {
	t.Helper()
	qr, err := h.e.PairQR(context.Background())
	if err != nil {
		t.Fatalf("PairQR: %v", err)
	}
	if qr != "payload-1" {
		t.Fatalf("PairQR = %q", qr)
	}
	return h.c.lastPair(t).epoch
}

func TestPairQRWithOwnerCheckAfterConnect(t *testing.T) {
	h := newHarness(t, newMock(false))
	h.start(0)
	deadline := h.clock.Now().Add(engine.PairTimeout)
	h.c.qrExpiry = h.clock.Now().Add(30 * time.Second)
	epoch := pairQR(t, h)
	h.notes.WaitFor(t, enginetest.Note{Kind: "qr", Payload: "payload-1", ExpiresAt: h.c.qrExpiry})
	h.c.emit(engine.PairingQR{Epoch: epoch, Payload: "payload-2", ExpiresAt: h.clock.Now().Add(60 * time.Second)})
	h.c.emit(engine.PairingQR{Epoch: epoch, Payload: "payload-3", ExpiresAt: h.clock.Now().Add(time.Hour)})
	h.c.emit(engine.PairingQR{Epoch: epoch + 100, Payload: "stale"})
	h.notes.WaitFor(t, enginetest.Note{Kind: "qr", Payload: "payload-2", ExpiresAt: h.clock.Now().Add(60 * time.Second)})
	h.notes.WaitFor(t, enginetest.Note{Kind: "qr", Payload: "payload-3", ExpiresAt: deadline})
	h.c.setPaired(true)
	h.c.emit(engine.Paired{Epoch: epoch})
	call := h.c.nextConnect(t)
	call.reply <- nil
	h.flush()
	h.wait(engine.StateConnecting, "", true)
	if h.notes.Count("paired") != 0 {
		t.Fatal("pairing succeeded before the owner check")
	}
	h.c.emit(engine.SelfNumbers{Epoch: call.epoch, Numbers: []string{other, owner}})
	h.wait(engine.StateConnected, "", true)
	h.notes.WaitFor(t, enginetest.Note{Kind: "paired", Identity: owner})
	if st := h.e.Status(); st.Identity != owner || !st.Since.Equal(h.clock.Now()) {
		t.Fatalf("status after pairing = %+v", st)
	}
	if h.notes.Count("qr") != 3 {
		t.Fatal("a stale QR payload was forwarded")
	}
	if h.c.lastPair(t).ctx.Err() == nil {
		t.Fatal("the pairing context was not released after pairing")
	}
}

func TestPairedWithKnownNumbers(t *testing.T) {
	h := newHarness(t, newMock(false))
	h.start(0)
	epoch := pairQR(t, h)
	h.c.setPaired(true, owner)
	h.c.emit(engine.Paired{Epoch: epoch, Numbers: []string{owner}})
	h.notes.WaitFor(t, enginetest.Note{Kind: "paired", Identity: owner})
	h.connected()
}

func TestPairingAllowedOnlyWhenUnpaired(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	h.connected()
	if _, err := h.e.PairQR(context.Background()); !errors.Is(err, engine.ErrAlreadyPaired) {
		t.Fatalf("PairQR while paired = %v", err)
	}
	if _, err := h.e.PairGoogle(context.Background(), map[string]string{"SID": "x"}); !errors.Is(err, engine.ErrAlreadyPaired) {
		t.Fatalf("PairGoogle while paired = %v", err)
	}
}

func TestPairingInProgress(t *testing.T) {
	h := newHarness(t, newMock(false))
	h.start(0)
	pairQR(t, h)
	if _, err := h.e.PairQR(context.Background()); !errors.Is(err, engine.ErrPairingInProgress) {
		t.Fatalf("second PairQR = %v", err)
	}
}

func TestPairingCanBeRetriedAtOnce(t *testing.T) {
	h := newHarness(t, newMock(false))
	h.start(0)
	h.c.pairErr = errors.New("phone relay refused")
	for i := range 10 {
		if _, err := h.e.PairQR(context.Background()); !errors.Is(err, engine.ErrPairFailed) {
			t.Fatalf("attempt %d = %v, want ErrPairFailed", i+1, err)
		}
		h.flush()
	}
	h.c.pairErr = nil
	if _, err := h.e.PairQR(context.Background()); err != nil {
		t.Fatalf("attempt after ten failures = %v", err)
	}
	enginetest.Eventually(t, func() bool { return h.notes.Count("rejected") == 10 }, "10 rejections")
	for _, n := range h.notes.Find("rejected") {
		if n.Reason != engine.RejectEngineError {
			t.Fatalf("a failed attempt was rejected as %q", n.Reason)
		}
	}
}

func TestPairingTimeoutAndLateCompletion(t *testing.T) {
	h := newHarness(t, newMock(false))
	h.start(0)
	epoch := pairQR(t, h)
	h.clock.WaitTimer(t, engine.PairTimeout)
	h.clock.Advance(engine.PairTimeout)
	h.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectTimeout})
	if h.c.lastPair(t).ctx.Err() == nil {
		t.Fatal("the pairing context was not cancelled on timeout")
	}
	h.c.setPaired(true)
	h.c.emit(engine.Paired{Epoch: epoch})
	h.wait(engine.StateUnpaired, "", false)
	h.c.noConnect(t)
	assertLateCompletionNotes(t, h, engine.RejectTimeout)
}

func assertLateCompletionNotes(t *testing.T, h *harness, reason engine.RejectReason) {
	t.Helper()
	enginetest.Eventually(t, func() bool {
		loggedOut := false
		for _, n := range h.notes.Find("state") {
			switch {
			case n.Status.State == engine.StateDisconnected && n.Status.Reason == engine.ReasonLoggedOut:
				loggedOut = true
			case loggedOut && n.Status.State == engine.StateUnpaired:
				return true
			}
		}
		return false
	}, "unpaired after the late session was logged out")
	if got := h.notes.Find("rejected"); len(got) != 1 || got[0].Reason != reason {
		t.Fatalf("rejections for one attempt = %+v, want one %q", got, reason)
	}
	for _, n := range h.notes.Find("state") {
		if n.Status.Reason == engine.ReasonOwnerMismatch {
			t.Fatalf("a late completion was reported as an owner mismatch: %+v", n.Status)
		}
	}
}

func TestPairingCallerGivesUp(t *testing.T) {
	c := newMock(false)
	c.pairBlock = make(chan struct{})
	h := newHarness(t, c)
	h.start(0)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := h.e.PairQR(ctx)
		done <- err
	}()
	enginetest.Eventually(t, func() bool { c.mu.Lock(); defer c.mu.Unlock(); return len(c.pairs) == 1 }, "the pairing call")
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("PairQR = %v, want context.Canceled", err)
	}
	h.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectCancelled})
	if h.c.lastPair(t).ctx.Err() == nil {
		t.Fatal("the pairing context outlived the caller")
	}
	close(c.pairBlock)
}

func TestPairingFailedEvent(t *testing.T) {
	h := newHarness(t, newMock(false))
	h.start(0)
	code, err := h.e.PairGoogle(context.Background(), map[string]string{"SID": "a", "OSID": "b"})
	if err != nil || code != "payload-1" {
		t.Fatalf("PairGoogle = %q, %v", code, err)
	}
	call := h.c.lastPair(t)
	if call.cookies["SID"] != "a" || call.cookies["OSID"] != "b" {
		t.Fatalf("cookies were not passed through: %v", call.cookies)
	}
	deadline := h.clock.Now().Add(engine.PairTimeout)
	h.notes.WaitFor(t, enginetest.Note{Kind: "emoji", Payload: "payload-1", ExpiresAt: deadline})
	h.c.emit(engine.PairingEmoji{Epoch: call.epoch, Emoji: "again"})
	h.notes.WaitFor(t, enginetest.Note{Kind: "emoji", Payload: "again", ExpiresAt: deadline})
	h.c.emit(engine.PairingFailed{Epoch: call.epoch, Reason: engine.RejectCancelled})
	h.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectCancelled})
	if _, err := h.e.PairQR(context.Background()); err != nil {
		t.Fatalf("PairQR after a declined attempt = %v", err)
	}
}

func TestPairGoogleRejectsBadCookies(t *testing.T) {
	h := newHarness(t, newMock(false))
	h.start(0)
	for _, jar := range []map[string]string{nil, {}, {"": "x"}, {"SID": ""}, {"SID": "a;b"}, {"SID": "a b"}, {"SID": strings.Repeat("x", 5000)}} {
		if _, err := h.e.PairGoogle(context.Background(), jar); !errors.Is(err, engine.ErrInvalidCookies) {
			t.Fatalf("PairGoogle(%v) = %v", jar, err)
		}
	}
}

func TestOwnerMismatchAfterPairing(t *testing.T) {
	c := newMock(false)
	c.logoutErrs = []error{errTransient, errTransient}
	h := newHarness(t, c)
	h.start(0)
	epoch := pairQR(t, h)
	c.setPaired(true)
	c.emit(engine.Paired{Epoch: epoch})
	call := c.nextConnect(t)
	call.reply <- nil
	h.flush()
	if ok := c.emit(engine.Message{Chat: chat(t, "1"), ID: "m1"}); ok {
		t.Fatal("a message was taken while the owner check was pending")
	}
	if h.sink.count() != 0 {
		t.Fatal("a message reached the sink while the owner check was pending")
	}
	c.emit(engine.SelfNumbers{Epoch: call.epoch, Numbers: []string{other}, Complete: true})
	h.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectOwnerMismatch})
	h.wait(engine.StateDisconnected, engine.ReasonOwnerMismatch, true)
	h.notes.WaitFor(t, enginetest.Note{Kind: "logout_failed", Attempt: 1})
	h.clock.WaitTimer(t, 2*time.Second)
	if _, err := h.e.PairQR(context.Background()); !errors.Is(err, engine.ErrAlreadyPaired) {
		t.Fatalf("PairQR during the logout = %v", err)
	}
	if err := h.e.Reconnect(); !errors.Is(err, engine.ErrOwnerMismatch) {
		t.Fatalf("Reconnect during the logout = %v", err)
	}
	h.clock.Advance(2 * time.Second)
	h.notes.WaitFor(t, enginetest.Note{Kind: "logout_failed", Attempt: 2})
	h.clock.WaitTimer(t, 4*time.Second)
	h.clock.Advance(4 * time.Second)
	h.wait(engine.StateUnpaired, "", false)
	if _, _, logouts := c.counts(); logouts != 3 {
		t.Fatalf("logouts = %d, want 3", logouts)
	}
	if h.notes.Count("paired") != 0 {
		t.Fatal("a rejected pairing was reported as successful")
	}
	if ok := c.emit(engine.Message{Chat: chat(t, "1"), ID: "m2"}); ok || h.sink.count() != 0 {
		t.Fatal("a message was handed on after the owner check failed")
	}
	if _, err := h.e.PairQR(context.Background()); err != nil {
		t.Fatalf("PairQR after the logout = %v", err)
	}
}

func TestOwnerNumberNeverLearned(t *testing.T) {
	c := newMock(false)
	h := newHarness(t, c)
	h.start(0)
	epoch := pairQR(t, h)
	c.setPaired(true)
	c.emit(engine.Paired{Epoch: epoch})
	call := c.nextConnect(t)
	call.reply <- nil
	h.clock.WaitTimer(t, engine.OwnerCheckWindow)
	h.clock.Advance(engine.OwnerCheckWindow - time.Millisecond)
	h.flush()
	if st := h.e.Status(); st.State != engine.StateConnecting {
		t.Fatalf("status before the window closed = %+v", st)
	}
	h.clock.Advance(time.Millisecond)
	h.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectOwnerMismatch})
	h.wait(engine.StateUnpaired, "", false)
}

func TestOwnerWindowCountsOnlyTimeConnected(t *testing.T) {
	c := newMock(false)
	h := newHarness(t, c)
	h.start(0)
	epoch := pairQR(t, h)
	c.setPaired(true)
	c.emit(engine.Paired{Epoch: epoch})
	first := c.nextConnect(t)
	h.clock.Advance(2 * engine.OwnerCheckWindow)
	h.flush()
	if st := h.e.Status(); st.State != engine.StateConnecting || !st.Paired || h.notes.Count("rejected") != 0 {
		t.Fatal("the owner window ran out before any connection was up")
	}
	first.reply <- nil
	h.clock.WaitTimer(t, engine.OwnerCheckWindow)
	h.clock.Advance(engine.OwnerCheckWindow - 20*time.Second)
	c.emit(engine.PhoneUnreachable{Epoch: first.epoch})
	h.flush()
	h.clock.Advance(engine.OwnerCheckWindow)
	c.emit(engine.PhoneReachable{Epoch: first.epoch})
	h.clock.WaitTimer(t, 20*time.Second)
	h.clock.Advance(10 * time.Second)
	c.emit(engine.Disconnected{Epoch: first.epoch})
	h.clock.WaitTimer(t, 2*time.Second)
	h.clock.Advance(engine.OwnerCheckWindow + 7*time.Second)
	second := c.nextConnect(t)
	h.flush()
	if st := h.e.Status(); st.State != engine.StateConnecting || !st.Paired || h.notes.Count("rejected") != 0 {
		t.Fatal("the owner window ran while the connection was down")
	}
	second.reply <- nil
	h.clock.WaitTimer(t, 10*time.Second)
	h.clock.Advance(10*time.Second - time.Millisecond)
	h.flush()
	if st := h.e.Status(); st.State != engine.StateConnecting || !st.Paired || h.notes.Count("rejected") != 0 {
		t.Fatal("the owner window ended early")
	}
	h.clock.Advance(time.Millisecond)
	h.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectOwnerMismatch})
	h.wait(engine.StateUnpaired, "", false)
}

func TestOwnerVerifiedRedialsAfterRefusals(t *testing.T) {
	c := newMock(false)
	h := newHarness(t, c)
	h.start(0)
	epoch := pairQR(t, h)
	c.setPaired(true)
	c.emit(engine.Paired{Epoch: epoch})
	call := c.nextConnect(t)
	call.reply <- nil
	h.flush()
	if c.emit(engine.Conversation{Chat: chat(t, "7")}) {
		t.Fatal("conversation metadata was taken while the owner check was pending")
	}
	c.setPaired(true, owner)
	c.emit(engine.SelfNumbers{Epoch: call.epoch, Numbers: []string{owner}})
	redial := c.nextConnect(t)
	if redial.epoch <= call.epoch {
		t.Fatalf("redial epoch %d is not newer than %d", redial.epoch, call.epoch)
	}
	redial.reply <- nil
	h.wait(engine.StateConnected, "", true)
	if !c.emit(engine.Message{Chat: chat(t, "7"), ID: "m1"}) || h.sink.count() != 1 {
		t.Fatal("a message was not handed on after the owner check passed")
	}
}

func TestStoredSessionOwnerCheck(t *testing.T) {
	t.Run("stored numbers without the owner stay pending until the SIM data", func(t *testing.T) {
		h := newHarness(t, newMock(true, other))
		h.start(0)
		call := h.c.nextConnect(t)
		call.reply <- nil
		h.wait(engine.StateConnecting, "", true)
		if h.c.emit(engine.Message{Chat: chat(t, "1"), ID: "m1"}) {
			t.Fatal("a message was taken with an unverified stored session")
		}
		h.c.emit(engine.SelfNumbers{Epoch: call.epoch, Numbers: []string{other}, Complete: true})
		h.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectOwnerMismatch})
		h.wait(engine.StateUnpaired, "", false)
	})
	t.Run("unknown numbers fail closed after the window", func(t *testing.T) {
		h := newHarness(t, newMock(true))
		h.start(0)
		call := h.c.nextConnect(t)
		call.reply <- nil
		h.clock.WaitTimer(t, engine.OwnerCheckWindow)
		h.flush()
		if st := h.e.Status(); st.State != engine.StateConnecting {
			t.Fatalf("status with an unverified owner = %+v", st)
		}
		h.clock.Advance(engine.OwnerCheckWindow)
		h.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectOwnerMismatch})
	})
	t.Run("numbers changing to another owner", func(t *testing.T) {
		h := newHarness(t, newMock(true, owner))
		h.start(0)
		call := h.connected()
		h.c.emit(engine.SelfNumbers{Epoch: call.epoch, Numbers: []string{other}})
		h.flush()
		if st := h.e.Status(); st.State != engine.StateConnected {
			t.Fatalf("a partial set without the owner changed the status to %+v", st)
		}
		h.c.emit(engine.SelfNumbers{Epoch: call.epoch, Numbers: []string{other}, Complete: true})
		h.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectOwnerMismatch})
		h.wait(engine.StateUnpaired, "", false)
	})
	t.Run("checked again before a reconnect", func(t *testing.T) {
		h := newHarness(t, newMock(true, owner))
		h.start(0)
		call := h.connected()
		h.c.setPaired(true, other)
		h.c.emit(engine.Disconnected{Epoch: call.epoch})
		h.clock.WaitTimer(t, 2*time.Second)
		h.clock.Advance(2 * time.Second)
		redial := h.c.nextConnect(t)
		redial.reply <- nil
		h.wait(engine.StateConnecting, "", true)
		if h.c.emit(engine.Message{Chat: chat(t, "1"), ID: "m1"}) {
			t.Fatal("a message was taken after the stored numbers lost the owner")
		}
		h.clock.WaitTimer(t, engine.OwnerCheckWindow)
		h.clock.Advance(engine.OwnerCheckWindow)
		h.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectOwnerMismatch})
	})
	t.Run("a partial set without the owner waits for more", func(t *testing.T) {
		c := newMock(false)
		h := newHarness(t, c)
		h.start(0)
		epoch := pairQR(t, h)
		c.setPaired(true)
		c.emit(engine.Paired{Epoch: epoch})
		call := c.nextConnect(t)
		call.reply <- nil
		c.emit(engine.SelfNumbers{Epoch: call.epoch, Numbers: []string{other}})
		h.flush()
		if st := h.e.Status(); st.State != engine.StateConnecting || h.notes.Count("rejected") != 0 {
			t.Fatalf("a partial set rejected the owner: %+v", st)
		}
		c.setPaired(true, other, owner)
		c.emit(engine.SelfNumbers{Epoch: call.epoch, Numbers: []string{other, owner}, Complete: true})
		h.notes.WaitFor(t, enginetest.Note{Kind: "paired", Identity: owner})
		h.wait(engine.StateConnected, "", true)
	})
	t.Run("a partial set without the owner fails closed when the window ends", func(t *testing.T) {
		c := newMock(false)
		h := newHarness(t, c)
		h.start(0)
		epoch := pairQR(t, h)
		c.setPaired(true)
		c.emit(engine.Paired{Epoch: epoch})
		call := c.nextConnect(t)
		call.reply <- nil
		c.emit(engine.SelfNumbers{Epoch: call.epoch, Numbers: []string{other}})
		h.clock.WaitTimer(t, engine.OwnerCheckWindow)
		h.clock.Advance(engine.OwnerCheckWindow)
		h.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectOwnerMismatch})
		h.wait(engine.StateUnpaired, "", false)
	})
}

func TestBackoff(t *testing.T) {
	for _, tt := range []struct {
		name   string
		jitter func(time.Duration) time.Duration
		delays []time.Duration
	}{
		{name: "full", jitter: enginetest.MaxJitter, delays: []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second, 64 * time.Second, 128 * time.Second, 256 * time.Second, 5 * time.Minute, 5 * time.Minute}},
		{name: "half", jitter: enginetest.NoJitter, delays: []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second, 64 * time.Second, 128 * time.Second, 150 * time.Second, 150 * time.Second}},
		{name: "out of range jitter is clamped", jitter: func(d time.Duration) time.Duration { return 10 * d }, delays: []time.Duration{2 * time.Second, 4 * time.Second}},
		{name: "negative jitter is clamped", jitter: func(time.Duration) time.Duration { return -time.Hour }, delays: []time.Duration{time.Second, 2 * time.Second}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, newMock(true, owner))
			h.jitter = tt.jitter
			h.start(0)
			for _, d := range tt.delays {
				call := h.c.nextConnect(t)
				call.reply <- errTransient
				h.clock.WaitTimer(t, d)
				h.clock.Advance(d - time.Millisecond)
				h.c.noConnect(t)
				h.wait(engine.StateConnecting, "", true)
				h.clock.Advance(time.Millisecond)
			}
			h.connected()
		})
	}
}

func TestConnectAttemptsAreCounted(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	attempts := func() string {
		for _, line := range strings.Split(metricsText(t, h), "\n") {
			if strings.HasPrefix(line, "commsbroker_runner_connect_attempts_total ") {
				return line
			}
		}
		return "no commsbroker_runner_connect_attempts_total"
	}
	if got := attempts(); got != "commsbroker_runner_connect_attempts_total 0" {
		t.Fatalf("before the start: %s", got)
	}
	h.start(0)
	for i, d := range []time.Duration{2 * time.Second, 4 * time.Second} {
		h.c.nextConnect(t).reply <- errTransient
		h.clock.WaitTimer(t, d)
		h.flush()
		if got, want := attempts(), fmt.Sprintf("commsbroker_runner_connect_attempts_total %d", i+1); got != want {
			t.Fatalf("after %d failed attempts: %s, want %s", i+1, got, want)
		}
		h.clock.Advance(d)
	}
	h.connected()
	if got := attempts(); got != "commsbroker_runner_connect_attempts_total 3" {
		t.Fatalf("after two failures and a connection: %s", got)
	}
}

func TestStableConnectionResetsBackoff(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	call := h.c.nextConnect(t)
	call.reply <- errTransient
	h.clock.WaitTimer(t, 2*time.Second)
	h.clock.Advance(2 * time.Second)
	call = h.connected()
	h.c.emit(engine.Disconnected{Epoch: call.epoch})
	h.clock.WaitTimer(t, 4*time.Second)
	h.clock.Advance(4 * time.Second)
	call = h.connected()
	h.clock.Advance(engine.StableAfter)
	h.c.emit(engine.Disconnected{Epoch: call.epoch})
	h.clock.WaitTimer(t, 2*time.Second)
	h.clock.Advance(2 * time.Second)
	h.connected()
}

func TestReconnectWhileConnectingRedialsImmediately(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	call := h.c.nextConnect(t)
	call.reply <- errTransient
	h.clock.WaitTimer(t, 2*time.Second)
	if err := h.e.Reconnect(); err != nil {
		t.Fatalf("Reconnect: %v", err)
	}
	second := h.c.nextConnect(t)
	if err := h.e.Reconnect(); err != nil {
		t.Fatalf("Reconnect while dialing: %v", err)
	}
	third := h.c.nextConnect(t)
	if second.ctx.Err() == nil {
		t.Fatal("the superseded dial was not cancelled")
	}
	second.reply <- nil
	h.flush()
	if st := h.e.Status(); st.State != engine.StateConnecting {
		t.Fatalf("a superseded dial changed the state: %+v", st)
	}
	h.clock.Advance(time.Hour)
	third.reply <- nil
	h.wait(engine.StateConnected, "", true)
	h.c.noConnect(t)
}

func TestPermanentStops(t *testing.T) {
	for _, tt := range []struct {
		reason engine.Reason
		event  func(uint64) engine.Event
	}{
		{engine.ReasonReplaced, func(e uint64) engine.Event { return engine.Replaced{Epoch: e} }},
		{engine.ReasonConnectFailure, func(e uint64) engine.Event { return engine.ConnectFailure{Epoch: e} }},
		{engine.ReasonOutdated, func(e uint64) engine.Event { return engine.Outdated{Epoch: e} }},
	} {
		t.Run(string(tt.reason), func(t *testing.T) {
			h := newHarness(t, newMock(true, owner))
			h.start(0)
			call := h.connected()
			h.c.emit(tt.event(call.epoch))
			h.wait(engine.StateDisconnected, tt.reason, true)
			h.clock.Advance(time.Hour)
			h.c.noConnect(t)
			if _, err := h.e.PairQR(context.Background()); !errors.Is(err, engine.ErrAlreadyPaired) {
				t.Fatalf("PairQR = %v", err)
			}
			if err := h.e.Reconnect(); err != nil {
				t.Fatalf("Reconnect: %v", err)
			}
			h.connected()
		})
	}
}

func TestConnectErrorsAreClassified(t *testing.T) {
	for _, tt := range []struct {
		err    error
		reason engine.Reason
		paired bool
	}{
		{engine.ErrLoggedOut, engine.ReasonLoggedOut, false},
		{engine.ErrConnectRejected, engine.ReasonConnectFailure, true},
		{engine.ErrClientOutdated, engine.ReasonOutdated, true},
	} {
		t.Run(string(tt.reason), func(t *testing.T) {
			h := newHarness(t, newMock(true, owner))
			h.start(0)
			call := h.c.nextConnect(t)
			call.reply <- tt.err
			h.wait(engine.StateDisconnected, tt.reason, tt.paired)
			h.clock.Advance(time.Hour)
			h.c.noConnect(t)
		})
	}
}

func TestLoggedOut(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	call := h.connected()
	h.c.emit(engine.LoggedOut{Epoch: call.epoch})
	h.wait(engine.StateDisconnected, engine.ReasonLoggedOut, false)
	if _, wipes, _ := h.c.counts(); wipes != 1 {
		t.Fatalf("wipes = %d, want 1", wipes)
	}
	if err := h.e.Reconnect(); !errors.Is(err, engine.ErrNotPaired) {
		t.Fatalf("Reconnect after logout = %v", err)
	}
	h.clock.Advance(time.Hour)
	h.c.noConnect(t)
	epoch := pairQR(t, h)
	h.c.setPaired(true, owner)
	h.c.emit(engine.Paired{Epoch: epoch})
	h.connected()
	h.notes.WaitFor(t, enginetest.Note{Kind: "paired", Identity: owner})
}

func TestPhoneUnreachableAndBack(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	call := h.connected()
	before, _, _ := h.c.counts()
	h.c.emit(engine.PhoneUnreachable{Epoch: call.epoch})
	h.wait(engine.StateDisconnected, engine.ReasonPhoneUnreachable, true)
	if _, err := h.e.Send(context.Background(), engine.SendRequest{ID: engine.WireID("s1"), Chat: chat(t, "1"), Text: "x"}); !errors.Is(err, engine.ErrNotConnected) {
		t.Fatalf("Send while the phone is unreachable = %v", err)
	}
	if !h.c.emit(engine.Message{Chat: chat(t, "1"), ID: "m1"}) {
		t.Fatal("a message was refused while the phone was unreachable")
	}
	h.c.emit(engine.PhoneReachable{Epoch: call.epoch})
	h.wait(engine.StateConnected, "", true)
	h.c.noConnect(t)
	if after, _, _ := h.c.counts(); after != before {
		t.Fatal("the phone coming back caused a redial")
	}
	h.c.emit(engine.PhoneUnreachable{Epoch: call.epoch})
	h.wait(engine.StateDisconnected, engine.ReasonPhoneUnreachable, true)
	h.c.emit(engine.Disconnected{Epoch: call.epoch})
	h.wait(engine.StateConnecting, "", true)
	h.clock.WaitTimer(t, 2*time.Second)
	h.clock.Advance(2 * time.Second)
	h.connected()
}

func TestStaleEventsDoNotChangeState(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	old := h.connected()
	if err := h.e.Reconnect(); !errors.Is(err, engine.ErrAlreadyConnected) {
		t.Fatalf("Reconnect = %v", err)
	}
	h.c.emit(engine.Disconnected{Epoch: old.epoch})
	h.clock.WaitTimer(t, 2*time.Second)
	h.clock.Advance(2 * time.Second)
	current := h.connected()
	for _, ev := range []engine.Event{
		engine.Disconnected{Epoch: old.epoch},
		engine.LoggedOut{Epoch: old.epoch},
		engine.Replaced{Epoch: old.epoch},
		engine.Outdated{Epoch: old.epoch},
		engine.ConnectFailure{Epoch: old.epoch},
		engine.PhoneUnreachable{Epoch: old.epoch},
		engine.SelfNumbers{Epoch: old.epoch, Numbers: []string{other}, Complete: true},
		engine.Connected{Epoch: old.epoch},
		engine.Paired{Epoch: old.epoch},
		engine.PairingQR{Epoch: old.epoch, Payload: "x"},
		engine.PairingFailed{Epoch: old.epoch},
	} {
		h.c.emit(ev)
	}
	h.flush()
	if st := h.e.Status(); !enginetest.SameState(st, engine.Status{State: engine.StateConnected, Paired: true}) {
		t.Fatalf("stale events changed the status to %+v", st)
	}
	if h.notes.Count("rejected") != 0 || h.notes.Count("qr") != 0 {
		t.Fatalf("stale events produced notifications: %+v", h.notes.Notes())
	}
	h.c.emit(engine.Disconnected{Epoch: current.epoch})
	h.wait(engine.StateConnecting, "", true)
}

func TestConnectedEventDuringDial(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	call := h.c.nextConnect(t)
	h.c.emit(engine.Connected{Epoch: call.epoch})
	h.wait(engine.StateConnected, "", true)
	call.reply <- nil
	h.flush()
	h.wait(engine.StateConnected, "", true)
}

func TestDisconnectedDuringDial(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	call := h.c.nextConnect(t)
	h.c.emit(engine.Disconnected{Epoch: call.epoch})
	h.clock.WaitTimer(t, 2*time.Second)
	if call.ctx.Err() == nil {
		t.Fatal("the dial was not cancelled by the drop")
	}
	h.clock.Advance(2 * time.Second)
	h.connected()
}

func TestSinkRefusalRedials(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	call := h.connected()
	h.sink.setAccept(false)
	if h.c.emit(engine.Message{Chat: chat(t, "1"), ID: "m1"}) {
		t.Fatal("a refused message was reported as taken")
	}
	h.wait(engine.StateConnecting, "", true)
	if call.ctx.Err() == nil {
		t.Fatal("the refused connection's context was not cancelled")
	}
	h.clock.WaitTimer(t, 2*time.Second)
	h.sink.setAccept(true)
	h.clock.Advance(2 * time.Second)
	h.connected()
	if !h.c.emit(engine.Message{Chat: chat(t, "1"), ID: "m1"}) {
		t.Fatal("redelivery was refused")
	}
}

func TestSinkRefusalBeforeTheConnectReplyRedials(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	call := h.c.nextConnect(t)
	h.sink.setAccept(false)
	if h.c.emit(engine.Message{Chat: chat(t, "1"), ID: "m1"}) {
		t.Fatal("a refused message was reported as taken")
	}
	call.reply <- nil
	h.flush()
	if call.ctx.Err() == nil {
		t.Fatal("the connection that refused a delivery was kept")
	}
	h.wait(engine.StateConnecting, "", true)
	h.clock.WaitTimer(t, 2*time.Second)
	h.sink.setAccept(true)
	h.clock.Advance(2 * time.Second)
	redial := h.connected()
	if redial.epoch <= call.epoch {
		t.Fatalf("redial epoch %d is not newer than %d", redial.epoch, call.epoch)
	}
}

func TestStop(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	h.connected()
	before, _, _ := h.c.counts()
	h.e.Stop()
	h.e.Stop()
	if st := h.e.Status(); !enginetest.SameState(st, engine.Status{State: engine.StateDisconnected, Paired: true}) {
		t.Fatalf("status after Stop = %+v", st)
	}
	h.notes.WaitFor(t, enginetest.Note{Kind: "state", Status: engine.Status{State: engine.StateDisconnected, Paired: true, Identity: owner}})
	var b strings.Builder
	if err := h.reg.WriteText(&b); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(b.String(), "shutdown") || !strings.Contains(b.String(), `commsbroker_runner_engine_state{state="disconnected",reason=""} 1`) {
		t.Fatalf("the shutdown reason leaked into the metrics:\n%s", b.String())
	}
	if after, _, _ := h.c.counts(); after != before+1 {
		t.Fatalf("Stop did not disconnect: %d -> %d", before, after)
	}
	if err := h.e.Reconnect(); !errors.Is(err, engine.ErrStopped) {
		t.Fatalf("Reconnect after Stop = %v", err)
	}
	if _, err := h.e.PairQR(context.Background()); !errors.Is(err, engine.ErrStopped) {
		t.Fatalf("PairQR after Stop = %v", err)
	}
	if err := h.e.Start(context.Background(), 0); !errors.Is(err, engine.ErrStopped) {
		t.Fatalf("Start after Stop = %v", err)
	}
	if _, err := h.e.Send(context.Background(), engine.SendRequest{ID: engine.WireID("s"), Chat: chat(t, "1"), Text: "x"}); !errors.Is(err, engine.ErrNotConnected) {
		t.Fatalf("Send after Stop = %v", err)
	}
}

func TestStopWhileUnstarted(t *testing.T) {
	h := newHarness(t, newMock(false))
	h.e.Stop()
	if st := h.e.Status(); st.State != engine.StateDisconnected || st.Reason != engine.ReasonNone {
		t.Fatalf("status = %+v", st)
	}
}

func TestStopDuringOwnerLogout(t *testing.T) {
	c := newMock(true, other)
	c.logoutErrs = []error{errTransient, errTransient, errTransient}
	h := newHarness(t, c)
	h.start(0)
	call := c.nextConnect(t)
	call.reply <- nil
	c.emit(engine.SelfNumbers{Epoch: call.epoch, Numbers: []string{other}, Complete: true})
	h.notes.WaitFor(t, enginetest.Note{Kind: "logout_failed", Attempt: 1})
	h.e.Stop()
	h.clock.Advance(time.Hour)
	if st := h.e.Status(); st.State != engine.StateDisconnected || st.Reason != engine.ReasonNone {
		t.Fatalf("status = %+v", st)
	}
}

func TestPanicsAreContained(t *testing.T) {
	c := newMock(true, owner)
	var once sync.Once
	c.connectHook = func(uint64) error {
		var err error
		once.Do(func() { panic("connect blew up") })
		return err
	}
	h := newHarness(t, c)
	h.start(0)
	h.clock.WaitTimer(t, 2*time.Second)
	h.clock.Advance(2 * time.Second)
	h.wait(engine.StateConnected, "", true)
	c.sendFn = func(context.Context, engine.SendRequest) (engine.Sent, error) { panic("send blew up") }
	if _, err := h.e.Send(context.Background(), engine.SendRequest{ID: engine.WireID("s1"), Chat: chat(t, "1"), Text: "x"}); !errors.Is(err, engine.ErrOutcomeUnknown) {
		t.Fatalf("Send with a panicking client = %v", err)
	}
	h.sink.mu.Lock()
	h.sink.panics = true
	h.sink.mu.Unlock()
	if c.emit(engine.Message{Chat: chat(t, "1"), ID: "m"}) {
		t.Fatal("a panicking sink took the message")
	}
	h.wait(engine.StateConnecting, "", true)
}

func TestNotifierPanicsAreContained(t *testing.T) {
	c := newMock(true, owner)
	c.connectHook = func(uint64) error { return nil }
	e, err := engine.New(engine.Options{Client: c, Owner: owner, Notifier: panicNotifier{}})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Stop()
	if err := e.Start(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	enginetest.WaitStatus(t, e, engine.Status{State: engine.StateConnected, Paired: true})
}

type panicNotifier struct{ engine.NopNotifier }

func (panicNotifier) StateChanged(engine.Status) { panic("notifier blew up") }

func TestEventsAfterStopAreRefused(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	h.connected()
	h.e.Stop()
	if h.c.emit(engine.Message{Chat: chat(t, "1"), ID: "m"}) {
		t.Fatal("a message was taken after Stop")
	}
}

func TestSessionChangedIsForwarded(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	h.c.emit(engine.SessionChanged{})
	h.notes.WaitFor(t, enginetest.Note{Kind: "session"})
}

func TestGauges(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	h.connected()
	var b strings.Builder
	if err := h.reg.WriteText(&b); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"commsbroker_runner_paired 1\n", "commsbroker_runner_connected 1\n", `commsbroker_runner_engine_state{state="connected",reason=""} 1`, `commsbroker_runner_engine_state{state="connecting",reason=""} 0`} {
		if !strings.Contains(b.String(), want) {
			t.Fatalf("metrics lack %q:\n%s", want, b.String())
		}
	}
}

func TestRacesBetweenCallsAndEvents(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.c.connectHook = func(uint64) error { return nil }
	h.start(0)
	h.wait(engine.StateConnected, "", true)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for j := range 50 {
				switch (i + j) % 6 {
				case 0:
					_ = h.e.Reconnect()
				case 1:
					h.c.emit(engine.Disconnected{Epoch: uint64(j)})
				case 2:
					h.c.emit(engine.PhoneUnreachable{Epoch: uint64(j)})
				case 3:
					h.c.emit(engine.PhoneReachable{Epoch: uint64(j)})
				case 4:
					h.c.emit(engine.Message{Chat: chat(t, "1"), ID: "m"})
				case 5:
					_ = h.e.Status()
					h.clock.Advance(time.Second)
				}
			}
		})
	}
	wg.Wait()
	_ = h.e.Reconnect()
	h.clock.Advance(time.Hour)
	enginetest.Eventually(t, func() bool {
		_ = h.e.Reconnect()
		h.clock.Advance(time.Hour)
		return h.e.Status().State == engine.StateConnected
	}, "the engine to settle connected")
}

func TestStartRacingStop(t *testing.T) {
	for range 200 {
		c := newMock(false)
		e, err := engine.New(engine.Options{Client: c, Owner: owner})
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		var startErr error
		wg.Add(2)
		go func() { defer wg.Done(); startErr = e.Start(context.Background(), 0) }()
		go func() { defer wg.Done(); e.Stop() }()
		wg.Wait()
		st := e.Status()
		if st.State != engine.StateDisconnected {
			t.Fatalf("status after a racing Start and Stop = %+v, Start = %v", st, startErr)
		}
		if startErr != nil && !errors.Is(startErr, engine.ErrStopped) {
			t.Fatalf("Start = %v, want nil or ErrStopped", startErr)
		}
		c.mu.Lock()
		h := c.handler
		c.mu.Unlock()
		if h != nil {
			t.Fatal("the client handler stayed registered after Stop")
		}
	}
}

func TestOwnerLearnedJustBeforeARefusalRedials(t *testing.T) {
	for i := range 50 {
		c := newMock(false)
		h := newHarness(t, c)
		h.start(0)
		epoch := pairQR(t, h)
		c.setPaired(true)
		c.emit(engine.Paired{Epoch: epoch})
		call := c.nextConnect(t)
		call.reply <- nil
		h.flush()
		c.setPaired(true, owner)
		c.emit(engine.SelfNumbers{Epoch: call.epoch, Numbers: []string{owner}})
		if c.emit(engine.Conversation{Chat: chat(t, "7")}) {
			h.e.Stop()
			continue
		}
		redial := c.nextConnect(t)
		if redial.epoch <= call.epoch {
			t.Fatalf("run %d: redial epoch %d is not newer than %d", i, redial.epoch, call.epoch)
		}
		redial.reply <- nil
		h.wait(engine.StateConnected, "", true)
		h.e.Stop()
	}
}
