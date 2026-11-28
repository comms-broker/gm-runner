package engine

import (
	"context"
	"io"
	"time"
)

type Client interface {
	Paired() bool
	Numbers() []string
	Session() ([]byte, error)
	Connect(ctx context.Context, epoch uint64) error
	Disconnect()
	PairQR(ctx context.Context, epoch uint64) (payload string, expiresAt time.Time, err error)
	PairGoogle(ctx context.Context, epoch uint64, cookies map[string]string) (string, error)
	Logout(ctx context.Context) error
	Wipe()
	Detach() (unpair func(ctx context.Context) error)
	OnEvent(handler func(Event) bool) (cancel func())
	Send(ctx context.Context, req SendRequest) (Sent, error)
	FetchMedia(ctx context.Context, m Media) (io.ReadCloser, error)
}

type SendRequest struct {
	ID      string
	Chat    ChatID
	Text    string
	ReplyTo string
}

type Sent struct {
	ID        string
	Chat      ChatID
	Timestamp time.Time
}

type HistoryRequest struct {
	Chat   ChatID
	Before time.Time
	Count  int
}

type MediaLimits struct {
	MaxBytes     int64
	Deadline     time.Duration
	StallTimeout time.Duration
}

const (
	DefaultMediaMaxBytes     = int64(100 << 20)
	DefaultMediaDeadline     = 2 * time.Minute
	DefaultMediaStallTimeout = 30 * time.Second
)

func (l MediaLimits) withDefaults() MediaLimits {
	if l.MaxBytes <= 0 {
		l.MaxBytes = DefaultMediaMaxBytes
	}
	if l.Deadline <= 0 {
		l.Deadline = DefaultMediaDeadline
	}
	if l.StallTimeout <= 0 {
		l.StallTimeout = DefaultMediaStallTimeout
	}
	return l
}

type Notifier interface {
	StateChanged(Status)
	PairingQR(payload string, expiresAt time.Time)
	PairingEmoji(emoji string, expiresAt time.Time)
	PairingSucceeded(identity string)
	PairingRejected(reason RejectReason)
	LogoutFailed(attempt int)
	SessionChanged()
}

type NopNotifier struct{}

func (NopNotifier) StateChanged(Status)            {}
func (NopNotifier) PairingQR(string, time.Time)    {}
func (NopNotifier) PairingEmoji(string, time.Time) {}
func (NopNotifier) PairingSucceeded(string)        {}
func (NopNotifier) PairingRejected(RejectReason)   {}
func (NopNotifier) LogoutFailed(int)               {}
func (NopNotifier) SessionChanged()                {}
