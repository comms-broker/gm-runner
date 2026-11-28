package enginetest

import (
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
)

func TestClockFiresDueTimersInOrder(t *testing.T) {
	c := NewClock()
	start := c.Now()
	late := c.After(2 * time.Second)
	early := c.After(time.Second)
	now := c.After(0)
	select {
	case <-now:
	default:
		t.Fatal("a zero duration did not fire at once")
	}
	if !c.HasTimer(time.Second) || !c.HasTimer(2*time.Second) || c.HasTimer(3*time.Second) {
		t.Fatal("HasTimer disagrees with the registered timers")
	}
	c.Advance(time.Second)
	select {
	case at := <-early:
		if !at.Equal(start.Add(time.Second)) {
			t.Fatalf("fired at %v", at)
		}
	default:
		t.Fatal("a due timer did not fire")
	}
	select {
	case <-late:
		t.Fatal("a timer fired early")
	default:
	}
	c.WaitTimer(t, time.Second)
	c.Advance(time.Second)
	<-late
	if MaxJitter(time.Second) != time.Second || NoJitter(time.Second) != 0 {
		t.Fatal("jitter helpers")
	}
}

func TestRecorder(t *testing.T) {
	r := &Recorder{}
	r.StateChanged(engine.Status{State: engine.StateConnected})
	r.PairingQR("q")
	r.PairingEmoji("e")
	r.PairingSucceeded()
	r.PairingRejected(engine.RejectTimeout)
	r.LogoutFailed(2)
	r.SessionChanged()
	if len(r.Notes()) != 7 || r.Count("qr") != 1 || len(r.States()) != 1 || !r.Has(Note{Kind: "logout_failed", Attempt: 2}) {
		t.Fatalf("notes = %+v", r.Notes())
	}
	r.WaitFor(t, Note{Kind: "rejected", Reason: engine.RejectTimeout})
	Eventually(t, func() bool { return true }, "nothing")
}
