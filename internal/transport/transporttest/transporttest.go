// Package transporttest provides recording, scriptable in-memory fakes of the transport interfaces and a manual clock.
package transporttest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/comms-broker/gm-runner/internal/transport"
)

type Failure int

const (
	FailRetryable Failure = iota + 1
	FailPermanent
)

var (
	ErrInjected          = errors.New("transporttest: injected failure")
	ErrWrongKey          = errors.New("transporttest: ciphertext belongs to another key")
	ErrWrongContext      = errors.New("transporttest: encryption context does not match")
	ErrInvalidCiphertext = errors.New("transporttest: ciphertext is not valid")
)

type script struct {
	smu     sync.Mutex
	pending []Failure
	calls   int
}

func (s *script) failNext(n int, f Failure) {
	s.smu.Lock()
	defer s.smu.Unlock()
	for range n {
		s.pending = append(s.pending, f)
	}
}

func (s *script) take(op string) error {
	s.smu.Lock()
	defer s.smu.Unlock()
	s.calls++
	if len(s.pending) == 0 {
		return nil
	}
	f := s.pending[0]
	s.pending = s.pending[1:]
	if f == FailRetryable {
		return transport.Retryable(op, ErrInjected)
	}
	return transport.Permanent(op, ErrInjected)
}

func (s *script) callCount() int {
	s.smu.Lock()
	defer s.smu.Unlock()
	return s.calls
}

type Bus struct {
	script

	mu     sync.Mutex
	events []transport.Event
}

var _ transport.Bus = (*Bus)(nil)

func NewBus() *Bus { return &Bus{} }

func (b *Bus) FailNext(n int, f Failure) { b.failNext(n, f) }

func (b *Bus) Put(ctx context.Context, e transport.Event) error {
	if err := ctx.Err(); err != nil {
		return transport.Retryable("fake bus put", err)
	}
	if err := b.take("fake bus put"); err != nil {
		return err
	}
	if err := transport.ValidateEvent(e); err != nil {
		return err
	}
	e.Detail = bytes.Clone(e.Detail)
	e.Resources = slices.Clone(e.Resources)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.events = append(b.events, e)
	return nil
}

func (b *Bus) Calls() int { return b.callCount() }

func (b *Bus) Events() []transport.Event {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.events)
}

type sealed struct {
	keyID     string
	context   map[string]string
	plaintext []byte
}

type KMS struct {
	script

	mu    sync.Mutex
	blobs map[string]sealed
}

var _ transport.Decrypter = (*KMS)(nil)

func NewKMS() *KMS { return &KMS{blobs: make(map[string]sealed)} }

func (k *KMS) FailNext(n int, f Failure) { k.failNext(n, f) }

func (k *KMS) Encrypt(keyID string, plaintext []byte, encryptionContext map[string]string) ([]byte, error) {
	if err := transport.ValidateEncrypt(keyID, plaintext, encryptionContext); err != nil {
		return nil, err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	blob := []byte(fmt.Sprintf("fake-kms-blob-%06d", len(k.blobs)+1))
	k.blobs[string(blob)] = sealed{keyID: keyID, context: maps.Clone(encryptionContext), plaintext: bytes.Clone(plaintext)}
	return blob, nil
}

func (k *KMS) Decrypt(ctx context.Context, keyID string, ciphertext []byte, encryptionContext map[string]string) ([]byte, error) {
	const op = "fake kms decrypt"
	if err := ctx.Err(); err != nil {
		return nil, transport.Retryable(op, err)
	}
	if err := k.take(op); err != nil {
		return nil, err
	}
	if err := transport.ValidateDecrypt(keyID, ciphertext, encryptionContext); err != nil {
		return nil, err
	}
	k.mu.Lock()
	rec, ok := k.blobs[string(ciphertext)]
	k.mu.Unlock()
	switch {
	case !ok:
		return nil, transport.Permanent(op, ErrInvalidCiphertext)
	case rec.keyID != keyID:
		return nil, transport.Permanent(op, ErrWrongKey)
	case !maps.Equal(rec.context, encryptionContext):
		return nil, transport.Permanent(op, ErrWrongContext)
	}
	return bytes.Clone(rec.plaintext), nil
}

func (k *KMS) Calls() int { return k.callCount() }

type Clock struct {
	mu      sync.Mutex
	now     time.Time
	timers  []*timer
	changed chan struct{}
}

var _ transport.Clock = (*Clock)(nil)

type timer struct {
	clock    *Clock
	deadline time.Time
	c        chan time.Time
}

func NewClock(start time.Time) *Clock {
	return &Clock{now: start, changed: make(chan struct{})}
}

func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *Clock) NewTimer(d time.Duration) transport.Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &timer{clock: c, deadline: c.now.Add(d), c: make(chan time.Time, 1)}
	if d <= 0 {
		t.c <- c.now
		return t
	}
	c.timers = append(c.timers, t)
	c.broadcastLocked()
	return t
}

func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	slices.SortStableFunc(c.timers, func(a, b *timer) int { return a.deadline.Compare(b.deadline) })
	fired := 0
	for fired < len(c.timers) && !c.timers[fired].deadline.After(c.now) {
		c.timers[fired].c <- c.now
		fired++
	}
	c.timers = slices.Delete(c.timers, 0, fired)
	c.broadcastLocked()
}

func (c *Clock) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.timers)
}

func (c *Clock) NextDeadline() (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var earliest time.Time
	for _, t := range c.timers {
		if earliest.IsZero() || t.deadline.Before(earliest) {
			earliest = t.deadline
		}
	}
	return earliest, !earliest.IsZero()
}

func (c *Clock) WaitPending(ctx context.Context, n int) error {
	for {
		c.mu.Lock()
		if len(c.timers) >= n {
			c.mu.Unlock()
			return nil
		}
		ch := c.changed
		c.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return fmt.Errorf("waiting for %d pending timers: %w", n, ctx.Err())
		}
	}
}

func (c *Clock) broadcastLocked() {
	close(c.changed)
	c.changed = make(chan struct{})
}

func (t *timer) C() <-chan time.Time { return t.c }

func (t *timer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	i := slices.Index(t.clock.timers, t)
	if i < 0 {
		return false
	}
	t.clock.timers = slices.Delete(t.clock.timers, i, i+1)
	t.clock.broadcastLocked()
	return true
}
