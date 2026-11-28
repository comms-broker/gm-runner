package engine

import (
	"context"
	"crypto/rand"
	"io"
	"sync"
	"time"
)

func fillRandom(b []byte) {
	_, _ = rand.Read(b)
}

type guardedReader struct {
	body     io.ReadCloser
	cancel   context.CancelFunc
	limit    int64
	read     int64
	progress chan struct{}
	done     chan struct{}

	mu     sync.Mutex
	failed error
	closed bool
}

func newGuardedReader(body io.ReadCloser, cancel context.CancelFunc, clock Clock, limits MediaLimits) *guardedReader {
	g := &guardedReader{body: body, cancel: cancel, limit: limits.MaxBytes, progress: make(chan struct{}, 1), done: make(chan struct{})}
	deadline := clock.After(limits.Deadline)
	go g.watch(clock, deadline, limits)
	return g
}

func (g *guardedReader) watch(clock Clock, deadline <-chan time.Time, limits MediaLimits) {
	stall := clock.After(limits.StallTimeout)
	for {
		select {
		case <-g.done:
			return
		case <-deadline:
			g.fail(ErrMediaDeadline)
			return
		case <-stall:
			g.fail(ErrMediaStalled)
			return
		case <-g.progress:
			stall = clock.After(limits.StallTimeout)
		}
	}
}

func (g *guardedReader) fail(err error) {
	g.mu.Lock()
	if g.failed == nil && !g.closed {
		g.failed = err
	}
	g.cancel()
	g.mu.Unlock()
	_ = g.body.Close()
}

func (g *guardedReader) err() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.failed
}

func (g *guardedReader) Read(p []byte) (int, error) {
	if err := g.err(); err != nil {
		return 0, err
	}
	n, err := g.body.Read(p)
	if failed := g.err(); failed != nil {
		return 0, failed
	}
	if n > 0 {
		g.read += int64(n)
		if g.read > g.limit {
			g.fail(ErrMediaTooLarge)
			return 0, ErrMediaTooLarge
		}
		select {
		case g.progress <- struct{}{}:
		default:
		}
	}
	return n, err
}

func (g *guardedReader) Close() error {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return nil
	}
	g.closed = true
	g.mu.Unlock()
	close(g.done)
	g.cancel()
	return g.body.Close()
}
