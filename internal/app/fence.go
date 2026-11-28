package app

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
)

var errFenced = errors.New("app: writes are fenced off after the lease ended")

const fenceWait = InboxTimeout

type fence struct {
	mu     sync.RWMutex
	ctx    context.Context
	cancel context.CancelFunc
	now    func() time.Time
	wait   time.Duration
	begun  atomic.Int64
	once   sync.Once
	result closure
}

type closure struct {
	At     time.Time
	Writes int64
	Held   bool
}

func newFence(now func() time.Time, wait time.Duration) *fence {
	ctx, cancel := context.WithCancel(context.Background())
	return &fence{ctx: ctx, cancel: cancel, now: now, wait: wait}
}

func (f *fence) do(write func() error) error {
	if !f.mu.TryRLock() {
		return errFenced
	}
	defer f.mu.RUnlock()
	f.begun.Add(1)
	return write()
}

func (f *fence) sink(handle func(engine.Event) bool, fenced func()) func(engine.Event) bool {
	return func(ev engine.Event) bool {
		taken := false
		if err := f.do(func() error {
			taken = handle(ev)
			return nil
		}); err != nil {
			fenced()
		}
		return taken
	}
}

func (f *fence) close(ctx context.Context) closure {
	f.once.Do(func() {
		f.cancel()
		locked := make(chan closure, 1)
		go func() {
			// The write side is never released: TryRLock fails from here on.
			f.mu.Lock()
			locked <- closure{At: f.now(), Writes: f.begun.Load(), Held: true}
		}()
		timer := time.NewTimer(f.wait)
		defer timer.Stop()
		select {
		case f.result = <-locked:
		case <-timer.C:
		case <-ctx.Done():
		}
	})
	return f.result
}
