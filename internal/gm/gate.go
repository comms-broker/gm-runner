package gm

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
)

var errAckDeferred = errors.New("gm: acknowledgement deferred until delivery is durable")

const (
	ackPath     = "/AckMessages"
	receivePath = "/ReceiveMessages"
)

type ackGate struct {
	inner http.RoundTripper

	mu      sync.Mutex
	busy    int
	tainted bool
}

func newAckGate(inner http.RoundTripper) *ackGate {
	return &ackGate{inner: inner}
}

func (g *ackGate) RoundTrip(req *http.Request) (*http.Response, error) {
	if strings.HasSuffix(req.URL.Path, ackPath) && !g.open() {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, errAckDeferred
	}
	resp, err := g.inner.RoundTrip(req)
	if err != nil || resp == nil || resp.Body == nil || !strings.HasSuffix(req.URL.Path, receivePath) {
		return resp, err
	}
	resp.Body = &gatedBody{gate: g, body: resp.Body}
	return resp, nil
}

func (g *ackGate) open() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.busy == 0 && !g.tainted
}

func (g *ackGate) taint() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.tainted = true
}

func (g *ackGate) isTainted() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.tainted
}

func (g *ackGate) hold() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.busy++
}

func (g *ackGate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.busy--
}

type gatedBody struct {
	gate    *ackGate
	body    io.ReadCloser
	mu      sync.Mutex
	holding bool
}

func (b *gatedBody) settle(hold bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case hold && !b.holding:
		b.gate.hold()
	case !hold && b.holding:
		b.gate.release()
	}
	b.holding = hold
}

func (b *gatedBody) Read(p []byte) (int, error) {
	b.settle(false)
	n, err := b.body.Read(p)
	if n > 0 {
		b.settle(true)
	}
	return n, err
}

func (b *gatedBody) Close() error {
	b.settle(false)
	return b.body.Close()
}
