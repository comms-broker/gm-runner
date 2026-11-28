// Package transport defines the event bus and key decryption contracts of the runner and their error classification.
package transport

import (
	"context"
	"time"
)

type Event struct {
	Source     string
	DetailType string
	Detail     []byte
	Resources  []string
}

type Bus interface {
	Put(ctx context.Context, e Event) error
}

type Decrypter interface {
	Decrypt(ctx context.Context, keyID string, ciphertext []byte, encryptionContext map[string]string) ([]byte, error)
}

type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

type Clock interface {
	Now() time.Time
	NewTimer(d time.Duration) Timer
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

func (systemClock) NewTimer(d time.Duration) Timer { return systemTimer{time.NewTimer(d)} }

type systemTimer struct{ t *time.Timer }

func (s systemTimer) C() <-chan time.Time { return s.t.C }

func (s systemTimer) Stop() bool { return s.t.Stop() }

var SystemClock Clock = systemClock{}
