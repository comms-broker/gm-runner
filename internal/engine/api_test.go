package engine_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/engine/enginetest"
)

func metricsText(t *testing.T, h *harness) string {
	t.Helper()
	var b strings.Builder
	if err := h.reg.WriteText(&b); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func TestConnect(t *testing.T) {
	t.Run("before start", func(t *testing.T) {
		h := newHarness(t, newMock(true, owner))
		if err := h.e.Connect(); !errors.Is(err, engine.ErrNotStarted) {
			t.Fatalf("Connect = %v", err)
		}
	})
	t.Run("unpaired", func(t *testing.T) {
		h := newHarness(t, newMock(false))
		h.start(0)
		if err := h.e.Connect(); !errors.Is(err, engine.ErrNotPaired) {
			t.Fatalf("Connect = %v", err)
		}
	})
	t.Run("idempotent while connecting and connected", func(t *testing.T) {
		h := newHarness(t, newMock(true, owner))
		h.start(0)
		call := h.c.nextConnect(t)
		if err := h.e.Connect(); err != nil {
			t.Fatalf("Connect while connecting = %v", err)
		}
		h.c.noConnect(t)
		call.reply <- nil
		h.wait(engine.StateConnected, "", true)
		if err := h.e.Connect(); err != nil {
			t.Fatalf("Connect while connected = %v", err)
		}
		h.c.emit(engine.PhoneUnreachable{Epoch: call.epoch})
		h.wait(engine.StateDisconnected, engine.ReasonPhoneUnreachable, true)
		if err := h.e.Connect(); err != nil {
			t.Fatalf("Connect while the phone is unreachable = %v", err)
		}
		h.c.noConnect(t)
	})
	t.Run("a stopped session reconnects", func(t *testing.T) {
		h := newHarness(t, newMock(true, owner))
		h.start(engine.MaxRecentStarts + 1)
		h.wait(engine.StateDisconnected, engine.ReasonRestartBudget, true)
		if err := h.e.Connect(); err != nil {
			t.Fatalf("Connect = %v", err)
		}
		call := h.connected()
		h.c.emit(engine.Replaced{Epoch: call.epoch})
		h.wait(engine.StateDisconnected, engine.ReasonReplaced, true)
		if err := h.e.Connect(); err != nil {
			t.Fatalf("Connect after replaced = %v", err)
		}
		h.connected()
	})
}

func TestLogout(t *testing.T) {
	t.Run("unpairs, wipes and allows pairing again", func(t *testing.T) {
		c := newMock(true, owner)
		c.logoutErrs = []error{errTransient}
		h := newHarness(t, c)
		h.start(0)
		h.connected()
		done := make(chan error, 1)
		go func() { done <- h.e.Logout(context.Background()) }()
		h.notes.WaitFor(t, enginetest.Note{Kind: "logout_failed", Attempt: 1})
		h.wait(engine.StateDisconnected, engine.ReasonLoggedOut, false)
		if blob, _ := c.Session(); blob != nil {
			t.Fatal("the session survived a logout whose remote unpair is still being retried")
		}
		if _, wipes, _ := c.counts(); wipes != 1 {
			t.Fatalf("wipes before the remote unpair succeeded = %d, want 1", wipes)
		}
		if _, err := h.e.PairQR(context.Background()); !errors.Is(err, engine.ErrPairingNotAllowed) {
			t.Fatalf("PairQR during the logout = %v", err)
		}
		if err := h.e.Connect(); err == nil {
			t.Fatal("Connect during the logout succeeded")
		}
		if _, err := h.e.Send(context.Background(), engine.SendRequest{ID: engine.WireID("x"), Chat: chat(t, "1"), Text: "x"}); !errors.Is(err, engine.ErrNotConnected) {
			t.Fatalf("Send during the logout = %v", err)
		}
		h.clock.WaitTimer(t, 2*time.Second)
		h.clock.Advance(2 * time.Second)
		if err := <-done; err != nil {
			t.Fatalf("Logout = %v", err)
		}
		h.wait(engine.StateDisconnected, engine.ReasonLoggedOut, false)
		if _, wipes, logouts := c.counts(); wipes == 0 || logouts != 2 {
			t.Fatalf("wipes %d, logouts %d", wipes, logouts)
		}
		if st := h.e.Status(); st.Identity != "" {
			t.Fatalf("identity after logout = %q", st.Identity)
		}
		if _, err := h.e.PairQR(context.Background()); err != nil {
			t.Fatalf("PairQR after logout = %v", err)
		}
	})
	t.Run("caller gives up while the logout continues", func(t *testing.T) {
		c := newMock(true, owner)
		c.logoutErrs = []error{errTransient}
		h := newHarness(t, c)
		h.start(0)
		h.connected()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- h.e.Logout(ctx) }()
		h.notes.WaitFor(t, enginetest.Note{Kind: "logout_failed", Attempt: 1})
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("Logout = %v", err)
		}
		h.clock.WaitTimer(t, 2*time.Second)
		h.clock.Advance(2 * time.Second)
		h.wait(engine.StateDisconnected, engine.ReasonLoggedOut, false)
	})
	t.Run("without a session", func(t *testing.T) {
		h := newHarness(t, newMock(false))
		h.start(0)
		if err := h.e.Logout(context.Background()); err != nil {
			t.Fatalf("Logout = %v", err)
		}
		h.wait(engine.StateUnpaired, "", false)
	})
	t.Run("stopping ends the wait", func(t *testing.T) {
		c := newMock(true, owner)
		c.logoutErrs = []error{errTransient, errTransient}
		h := newHarness(t, c)
		h.start(0)
		h.connected()
		done := make(chan error, 1)
		go func() { done <- h.e.Logout(context.Background()) }()
		h.notes.WaitFor(t, enginetest.Note{Kind: "logout_failed", Attempt: 1})
		h.e.Stop()
		if err := <-done; !errors.Is(err, engine.ErrStopped) {
			t.Fatalf("Logout = %v", err)
		}
	})
	t.Run("during an owner rejection", func(t *testing.T) {
		c := newMock(true, owner)
		c.logoutErrs = []error{errTransient}
		h := newHarness(t, c)
		h.start(0)
		call := h.connected()
		c.emit(engine.SelfNumbers{Epoch: call.epoch, Numbers: []string{other}, Complete: true})
		h.notes.WaitFor(t, enginetest.Note{Kind: "logout_failed", Attempt: 1})
		done := make(chan error, 1)
		go func() { done <- h.e.Logout(context.Background()) }()
		h.wait(engine.StateDisconnected, engine.ReasonLoggedOut, true)
		h.clock.WaitTimer(t, 2*time.Second)
		h.clock.Advance(2 * time.Second)
		if err := <-done; err != nil {
			t.Fatalf("Logout = %v", err)
		}
		h.wait(engine.StateDisconnected, engine.ReasonLoggedOut, false)
	})
}

func TestCancelPair(t *testing.T) {
	h := newHarness(t, newMock(false))
	h.start(0)
	h.e.CancelPair()
	epoch := pairQR(t, h)
	h.e.CancelPair()
	h.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectCancelled})
	if h.c.lastPair(t).ctx.Err() == nil {
		t.Fatal("the pairing context outlived CancelPair")
	}
	h.wait(engine.StateUnpaired, "", false)
	h.c.setPaired(true)
	h.c.emit(engine.Paired{Epoch: epoch})
	assertLateCompletionNotes(t, h, engine.RejectCancelled)
	h.wait(engine.StateUnpaired, "", false)
	if _, wipes, logouts := h.c.counts(); logouts != 1 || wipes != 1 {
		t.Fatalf("the late completion was not unpaired: logouts %d, wipes %d", logouts, wipes)
	}
	if _, err := h.e.PairQR(context.Background()); err != nil {
		t.Fatalf("PairQR after CancelPair = %v", err)
	}
}

func TestCancelPairWhileTheClientStarts(t *testing.T) {
	c := newMock(false)
	c.pairBlock = make(chan struct{})
	h := newHarness(t, c)
	h.start(0)
	done := make(chan error, 1)
	go func() {
		_, err := h.e.PairQR(context.Background())
		done <- err
	}()
	enginetest.Eventually(t, func() bool { c.mu.Lock(); defer c.mu.Unlock(); return len(c.pairs) == 1 }, "the pairing call")
	h.e.CancelPair()
	if err := <-done; !errors.Is(err, engine.ErrPairingCancelled) {
		t.Fatalf("PairQR = %v, want ErrPairingCancelled", err)
	}
	h.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectCancelled})
	h.flush()
	h.e.Stop()
	if n := h.notes.Count("rejected"); n != 1 {
		t.Fatalf("rejections = %+v", h.notes.Find("rejected"))
	}
	close(c.pairBlock)
}

func TestPairingFailedReasonsAreContractReasons(t *testing.T) {
	h := newHarness(t, newMock(false))
	h.start(0)
	epoch := pairQR(t, h)
	h.c.emit(engine.PairingFailed{Epoch: epoch, Reason: "declined"})
	h.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectEngineError})
	epoch = pairQR(t, h)
	h.c.emit(engine.PairingFailed{Epoch: epoch, Reason: engine.RejectTimeout})
	h.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectTimeout})
}

func TestPendingAndDrain(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	entered := make(chan struct{})
	release := make(chan struct{})
	h.sink.hook = func(engine.Event) {
		close(entered)
		<-release
	}
	h.start(0)
	h.connected()
	taken := make(chan bool, 1)
	go func() { taken <- h.c.emit(engine.Message{Chat: chat(t, "1"), ID: "m1"}) }()
	<-entered
	if n := h.e.Pending(); n != 1 {
		t.Fatalf("Pending = %d, want 1", n)
	}
	drained := make(chan error, 1)
	go func() { drained <- h.e.Drain(context.Background()) }()
	enginetest.Eventually(t, func() bool { return !h.c.emit(engine.Message{Chat: chat(t, "1"), ID: "m2"}) }, "a refusal while draining")
	select {
	case err := <-drained:
		t.Fatalf("Drain returned %v with an event in flight", err)
	case <-time.After(20 * time.Millisecond):
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if err := h.e.Drain(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Drain with a short deadline = %v", err)
	}
	close(release)
	if !<-taken {
		t.Fatal("the event in flight was refused")
	}
	if err := <-drained; err != nil {
		t.Fatalf("Drain = %v", err)
	}
	if n := h.e.Pending(); n != 0 {
		t.Fatalf("Pending after the drain = %d", n)
	}
	if text := metricsText(t, h); !strings.Contains(text, `commsbroker_runner_ingest_refused_total{reason="stopping"}`) {
		t.Fatalf("the refusal while draining was not counted:\n%s", text)
	}
}

func TestIngestCounters(t *testing.T) {
	h := newHarness(t, newMock(true))
	h.start(0)
	call := h.c.nextConnect(t)
	call.reply <- nil
	h.c.emit(engine.Message{Chat: chat(t, "1"), ID: "m1"})
	h.c.emit(engine.Dropped{Reason: engine.DropResync})
	h.c.emit(engine.Dropped{Reason: "made up"})
	h.c.setPaired(true, owner)
	h.c.emit(engine.SelfNumbers{Epoch: call.epoch, Numbers: []string{owner}})
	redial := h.c.nextConnect(t)
	redial.reply <- nil
	h.wait(engine.StateConnected, "", true)
	h.sink.setAccept(false)
	h.c.emit(engine.Message{Chat: chat(t, "1"), ID: "m1"})
	h.flush()
	if text := metricsText(t, h); strings.Contains(text, `reason="sink"`) {
		t.Fatalf("a refusal the sink accounts for itself was counted by the engine too:\n%s", text)
	}
	h.sink.mu.Lock()
	h.sink.panics = true
	h.sink.mu.Unlock()
	h.c.emit(engine.Message{Chat: chat(t, "1"), ID: "m2"})
	h.flush()
	text := metricsText(t, h)
	for _, want := range []string{
		`commsbroker_runner_ingest_refused_total{reason="owner_check"} 1`,
		`commsbroker_runner_ingest_refused_total{reason="sink"} 1`,
		`commsbroker_runner_ingest_dropped_total{reason="resync"} 1`,
		`commsbroker_runner_ingest_dropped_total{reason="other"} 1`,
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("metrics lack %q:\n%s", want, text)
		}
	}
}
