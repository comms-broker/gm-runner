package gm

import (
	"sync"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
)

type pollPhase uint8

const (
	pollIdle pollPhase = iota
	pollStarting
	pollReading
)

// libgm's long-poll goroutine races any Disconnect that does not reach it while it blocks in a body read, so others defer to it.
type poller struct {
	cli     *libgm.Client
	started chan struct{}

	mu     sync.Mutex
	phase  pollPhase
	closed bool
}

func newPoller(waitStart bool) *poller {
	p := &poller{started: make(chan struct{})}
	if !waitStart {
		close(p.started)
	}
	return p
}

func (p *poller) start(fn func() error) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return errSuperseded
	}
	p.phase = pollStarting
	p.mu.Unlock()
	err := fn()
	p.mu.Lock()
	p.phase = pollIdle
	close(p.started)
	p.mu.Unlock()
	return err
}

func (p *poller) isClosed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closed
}

func (p *poller) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	p.closed = true
	if p.phase == pollReading {
		p.cli.Disconnect()
	}
}

func (p *poller) admitRefresh() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed {
		return true
	}
	if p.phase != pollStarting {
		p.cli.Disconnect()
	}
	return false
}

func (p *poller) admitReceive() bool {
	<-p.started
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		p.cli.Disconnect()
		return false
	}
	return true
}

func (p *poller) reading() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		p.cli.Disconnect()
		return false
	}
	p.phase = pollReading
	return true
}

func (p *poller) readDone() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.phase == pollReading {
		p.phase = pollIdle
	}
}
