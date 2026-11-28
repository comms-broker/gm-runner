package events

import (
	"errors"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/safego"
)

type Notifier interface {
	StateNotifier
	QRNotifier
	EmojiNotifier
	SucceededNotifier
	RejectedNotifier
	LogoutFailedNotifier
	SessionNotifier
}

type StateNotifier interface {
	StateChanged(st engine.Status)
}

type QRNotifier interface {
	PairingQR(payload string, expiresAt time.Time)
}

type EmojiNotifier interface {
	PairingEmoji(emoji string, expiresAt time.Time)
}

type SucceededNotifier interface {
	PairingSucceeded(identity string)
}

type RejectedNotifier interface {
	PairingRejected(reason engine.RejectReason)
}

type LogoutFailedNotifier interface {
	LogoutFailed(attempt int)
}

type SessionNotifier interface {
	SessionChanged()
}

type Tee struct {
	state     []StateNotifier
	qr        []QRNotifier
	emoji     []EmojiNotifier
	succeeded []SucceededNotifier
	rejected  []RejectedNotifier
	logout    []LogoutFailedNotifier
	session   []SessionNotifier
}

var _ Notifier = (*Tee)(nil)

func NewTee(members ...any) (*Tee, error) {
	t := &Tee{}
	for _, m := range members {
		used := false
		if n, ok := m.(StateNotifier); ok {
			t.state, used = append(t.state, n), true
		}
		if n, ok := m.(QRNotifier); ok {
			t.qr, used = append(t.qr, n), true
		}
		if n, ok := m.(EmojiNotifier); ok {
			t.emoji, used = append(t.emoji, n), true
		}
		if n, ok := m.(SucceededNotifier); ok {
			t.succeeded, used = append(t.succeeded, n), true
		}
		if n, ok := m.(RejectedNotifier); ok {
			t.rejected, used = append(t.rejected, n), true
		}
		if n, ok := m.(LogoutFailedNotifier); ok {
			t.logout, used = append(t.logout, n), true
		}
		if n, ok := m.(SessionNotifier); ok {
			t.session, used = append(t.session, n), true
		}
		if !used {
			return nil, errors.New("events: a Tee member implements no notifier method")
		}
	}
	return t, nil
}

func fanOut[N any](name string, members []N, fn func(N)) {
	for _, m := range members {
		_ = safego.Call(name, func() error {
			fn(m)
			return nil
		})
	}
}

func (t *Tee) StateChanged(st engine.Status) {
	fanOut("events.tee.state", t.state, func(n StateNotifier) { n.StateChanged(st) })
}

func (t *Tee) PairingQR(payload string, expiresAt time.Time) {
	fanOut("events.tee.qr", t.qr, func(n QRNotifier) { n.PairingQR(payload, expiresAt) })
}

func (t *Tee) PairingEmoji(emoji string, expiresAt time.Time) {
	fanOut("events.tee.emoji", t.emoji, func(n EmojiNotifier) { n.PairingEmoji(emoji, expiresAt) })
}

func (t *Tee) PairingSucceeded(identity string) {
	fanOut("events.tee.succeeded", t.succeeded, func(n SucceededNotifier) { n.PairingSucceeded(identity) })
}

func (t *Tee) PairingRejected(reason engine.RejectReason) {
	fanOut("events.tee.rejected", t.rejected, func(n RejectedNotifier) { n.PairingRejected(reason) })
}

func (t *Tee) LogoutFailed(attempt int) {
	fanOut("events.tee.logout", t.logout, func(n LogoutFailedNotifier) { n.LogoutFailed(attempt) })
}

func (t *Tee) SessionChanged() {
	fanOut("events.tee.session", t.session, func(n SessionNotifier) { n.SessionChanged() })
}
