package gm

import (
	"context"
	"io"
	"math/rand/v2"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type silentGoogle struct {
	mu      sync.Mutex
	writers []*io.PipeWriter
}

func (g *silentGoogle) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		_ = req.Body.Close()
	}
	if strings.HasSuffix(req.URL.Path, receivePath) {
		pr, pw := io.Pipe()
		g.mu.Lock()
		g.writers = append(g.writers, pw)
		g.mu.Unlock()
		return respond(req, http.StatusOK, pr), nil
	}
	return respond(req, http.StatusNotFound, io.NopCloser(strings.NewReader(""))), nil
}

func (g *silentGoogle) closeAll() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, w := range g.writers {
		_ = w.Close()
	}
}

func longPolls() int {
	buf := make([]byte, 8<<20)
	n := runtime.Stack(buf, true)
	return strings.Count(string(buf[:n]), "libgm.(*Client).doLongPoll(")
}

func TestAbandonedDialsLeaveNoLongPoll(t *testing.T) {
	google := &silentGoogle{}
	t.Cleanup(google.closeAll)
	before := longPolls()
	for i := range 200 {
		c, _ := storedClient(t, google)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- c.Connect(ctx, uint64(i+1)) }()
		if d := rand.IntN(3); d > 0 {
			time.Sleep(time.Duration(rand.IntN(400*d)) * time.Microsecond)
		}
		if i%2 == 0 {
			cancel()
		} else {
			c.Disconnect()
			cancel()
		}
		<-done
		c.Disconnect()
	}
	deadline := time.Now().Add(20 * time.Second)
	for longPolls() > before {
		if time.Now().After(deadline) {
			t.Fatalf("%d libgm long polls outlived their abandoned dials", longPolls()-before)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
