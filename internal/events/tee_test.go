package events_test

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/events"
)

type recorder struct {
	mu    sync.Mutex
	calls []string
}

func (r *recorder) add(s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, s)
}

func (r *recorder) joined() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.calls, ",")
}

type full struct{ *recorder }

func (f full) StateChanged(st engine.Status)         { f.add("state:" + string(st.State)) }
func (f full) PairingQR(p string, _ time.Time)       { f.add("qr:" + p) }
func (f full) PairingEmoji(e string, _ time.Time)    { f.add("emoji:" + e) }
func (f full) PairingSucceeded(id string)            { f.add("succeeded:" + id) }
func (f full) PairingRejected(r engine.RejectReason) { f.add("rejected:" + string(r)) }
func (f full) LogoutFailed(n int)                    { f.add("logout:" + string(rune('0'+n))) }
func (f full) SessionChanged()                       { f.add("session") }

type sessionOnly struct{ *recorder }

func (s sessionOnly) SessionChanged() { s.add("session-only") }

type panicky struct{}

func (panicky) StateChanged(engine.Status) { panic("member bug") }
func (panicky) SessionChanged()            { panic("member bug") }

func TestTeeFansOutToFragments(t *testing.T) {
	a, b := &recorder{}, &recorder{}
	tee, err := events.NewTee(panicky{}, full{a}, sessionOnly{b})
	if err != nil {
		t.Fatal(err)
	}
	var n events.Notifier = tee
	n.StateChanged(engine.Status{State: engine.StateConnected})
	n.PairingQR("p", time.Time{})
	n.PairingEmoji("e", time.Time{})
	n.PairingSucceeded("id")
	n.PairingRejected(engine.RejectTimeout)
	n.LogoutFailed(2)
	n.SessionChanged()
	if got := a.joined(); got != "state:connected,qr:p,emoji:e,succeeded:id,rejected:timeout,logout:2,session" {
		t.Fatalf("full member got %s", got)
	}
	if got := b.joined(); got != "session-only" {
		t.Fatalf("session member got %s", got)
	}
}

func TestTeeRefusesUselessMembers(t *testing.T) {
	if _, err := events.NewTee(struct{}{}); err == nil {
		t.Fatal("a member without notifier methods was accepted")
	}
	tee, err := events.NewTee()
	if err != nil {
		t.Fatal(err)
	}
	tee.StateChanged(engine.Status{})
	tee.SessionChanged()
}
