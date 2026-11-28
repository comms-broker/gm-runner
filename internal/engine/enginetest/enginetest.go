// Package enginetest provides a manual clock, a recording notifier and polling helpers for tests of the engine and its clients.
package enginetest

import (
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
)

type waiter struct {
	at time.Time
	ch chan time.Time
}

type Clock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []waiter
}

func NewClock() *Clock {
	return &Clock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
}

func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *Clock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- c.now
		return ch
	}
	c.waiters = append(c.waiters, waiter{at: c.now.Add(d), ch: ch})
	return ch
}

func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	var due []waiter
	keep := c.waiters[:0]
	for _, w := range c.waiters {
		if !w.at.After(now) {
			due = append(due, w)
		} else {
			keep = append(keep, w)
		}
	}
	c.waiters = keep
	c.mu.Unlock()
	slices.SortStableFunc(due, func(a, b waiter) int { return a.at.Compare(b.at) })
	for _, w := range due {
		w.ch <- now
	}
}

func (c *Clock) HasTimer(after time.Duration) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	at := c.now.Add(after)
	for _, w := range c.waiters {
		if w.at.Equal(at) {
			return true
		}
	}
	return false
}

func (c *Clock) WaitTimer(t testing.TB, after time.Duration) {
	t.Helper()
	Eventually(t, func() bool { return c.HasTimer(after) }, "a timer due in %s", after)
}

func MaxJitter(d time.Duration) time.Duration { return d }

func NoJitter(time.Duration) time.Duration { return 0 }

func Eventually(t testing.TB, cond func() bool, what string, args ...any) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for "+what, args...)
		}
		time.Sleep(time.Millisecond)
	}
}

type Note struct {
	Kind      string
	Status    engine.Status
	Payload   string
	ExpiresAt time.Time
	Identity  string
	Reason    engine.RejectReason
	Attempt   int
}

type Recorder struct {
	mu    sync.Mutex
	notes []Note
}

func (r *Recorder) add(n Note) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.notes = append(r.notes, n)
}

func (r *Recorder) StateChanged(s engine.Status) {
	s.Since = time.Time{}
	r.add(Note{Kind: "state", Status: s})
}

func (r *Recorder) PairingQR(p string, expiresAt time.Time) {
	r.add(Note{Kind: "qr", Payload: p, ExpiresAt: expiresAt})
}

func (r *Recorder) PairingEmoji(e string, expiresAt time.Time) {
	r.add(Note{Kind: "emoji", Payload: e, ExpiresAt: expiresAt})
}

func (r *Recorder) PairingSucceeded(identity string) { r.add(Note{Kind: "paired", Identity: identity}) }

func (r *Recorder) PairingRejected(reason engine.RejectReason) {
	r.add(Note{Kind: "rejected", Reason: reason})
}
func (r *Recorder) LogoutFailed(attempt int) { r.add(Note{Kind: "logout_failed", Attempt: attempt}) }
func (r *Recorder) SessionChanged()          { r.add(Note{Kind: "session"}) }

func (r *Recorder) Notes() []Note {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.notes)
}

func (r *Recorder) Count(kind string) int {
	n := 0
	for _, note := range r.Notes() {
		if note.Kind == kind {
			n++
		}
	}
	return n
}

func (r *Recorder) Has(want Note) bool {
	return slices.Contains(r.Notes(), want)
}

func (r *Recorder) Find(kind string) []Note {
	var out []Note
	for _, n := range r.Notes() {
		if n.Kind == kind {
			out = append(out, n)
		}
	}
	return out
}

func (r *Recorder) States() []engine.Status {
	var out []engine.Status
	for _, n := range r.Notes() {
		if n.Kind == "state" {
			out = append(out, n.Status)
		}
	}
	return out
}

func (r *Recorder) WaitFor(t testing.TB, want Note) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !r.Has(want) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for notification %+v, have %+v", want, r.Notes())
		}
		time.Sleep(time.Millisecond)
	}
}

func WaitStatus(t testing.TB, e *engine.Engine, want engine.Status) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !SameState(e.Status(), want) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for status %+v, have %+v", want, e.Status())
		}
		time.Sleep(time.Millisecond)
	}
}

func SameState(have, want engine.Status) bool {
	return have.State == want.State && have.Reason == want.Reason && have.Paired == want.Paired
}
