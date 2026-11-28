package engine_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
)

func media(t *testing.T, size int64) engine.Media {
	t.Helper()
	m, err := engine.NewMedia("media-1", bytes.Repeat([]byte{7}, engine.MediaKeySize), "image/png", size, engine.MediaImage)
	if err != nil {
		t.Fatalf("NewMedia: %v", err)
	}
	return m
}

type blockingBody struct {
	data   *bytes.Reader
	block  chan struct{}
	closed chan struct{}
}

func newBlockingBody(prefix []byte) *blockingBody {
	return &blockingBody{data: bytes.NewReader(prefix), block: make(chan struct{}), closed: make(chan struct{})}
}

func (b *blockingBody) Read(p []byte) (int, error) {
	if b.data.Len() > 0 {
		return b.data.Read(p)
	}
	select {
	case <-b.block:
		return 0, io.EOF
	case <-b.closed:
		return 0, errors.New("closed")
	}
}

func (b *blockingBody) Close() error {
	select {
	case <-b.closed:
	default:
		close(b.closed)
	}
	return nil
}

func connectedHarness(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	h.connected()
	return h
}

func TestFetchMediaStreams(t *testing.T) {
	h := connectedHarness(t)
	payload := bytes.Repeat([]byte("p"), 1000)
	var got engine.Media
	h.c.mu.Lock()
	h.c.fetchFn = func(_ context.Context, m engine.Media) (io.ReadCloser, error) {
		got = m
		return io.NopCloser(bytes.NewReader(payload)), nil
	}
	h.c.mu.Unlock()
	m := media(t, 1000)
	rc, err := h.e.FetchMedia(context.Background(), m, engine.MediaLimits{MaxBytes: 1000})
	if err != nil {
		t.Fatalf("FetchMedia: %v", err)
	}
	data, err := io.ReadAll(rc)
	if err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("read %d bytes, %v", len(data), err)
	}
	if err := rc.Close(); err != nil {
		t.Fatal(err)
	}
	if err := rc.Close(); err != nil {
		t.Fatal(err)
	}
	if !got.Equal(m) {
		t.Fatal("the client got another descriptor")
	}
}

func TestFetchMediaSizeCap(t *testing.T) {
	h := connectedHarness(t)
	h.c.mu.Lock()
	h.c.fetchFn = func(context.Context, engine.Media) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(make([]byte, 5000))), nil
	}
	h.c.mu.Unlock()
	if _, err := h.e.FetchMedia(context.Background(), media(t, 2000), engine.MediaLimits{MaxBytes: 1000}); !errors.Is(err, engine.ErrMediaTooLarge) {
		t.Fatalf("declared size over the cap = %v", err)
	}
	rc, err := h.e.FetchMedia(context.Background(), media(t, 10), engine.MediaLimits{MaxBytes: 1000})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	if _, err := io.ReadAll(rc); !errors.Is(err, engine.ErrMediaTooLarge) {
		t.Fatalf("stream over the cap = %v", err)
	}
	if _, err := rc.Read(make([]byte, 1)); !errors.Is(err, engine.ErrMediaTooLarge) {
		t.Fatalf("read after failure = %v", err)
	}
}

func TestFetchMediaStallAndDeadline(t *testing.T) {
	for _, tt := range []struct {
		name    string
		limits  engine.MediaLimits
		advance []time.Duration
		want    error
	}{
		{name: "stall", limits: engine.MediaLimits{StallTimeout: 10 * time.Second, Deadline: time.Hour}, advance: []time.Duration{10 * time.Second}, want: engine.ErrMediaStalled},
		{name: "deadline", limits: engine.MediaLimits{StallTimeout: 10 * time.Second, Deadline: 8 * time.Second}, advance: []time.Duration{6 * time.Second, time.Second}, want: engine.ErrMediaDeadline},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := connectedHarness(t)
			body := newBlockingBody([]byte("abc"))
			var fetchCtx context.Context
			h.c.mu.Lock()
			h.c.fetchFn = func(ctx context.Context, _ engine.Media) (io.ReadCloser, error) {
				fetchCtx = ctx
				return body, nil
			}
			h.c.mu.Unlock()
			rc, err := h.e.FetchMedia(context.Background(), media(t, 3), tt.limits)
			if err != nil {
				t.Fatal(err)
			}
			defer rc.Close()
			buf := make([]byte, 10)
			h.clock.Advance(time.Second)
			if n, err := rc.Read(buf); n != 3 || err != nil {
				t.Fatalf("first read = %d, %v", n, err)
			}
			h.clock.WaitTimer(t, tt.limits.StallTimeout)
			done := make(chan error, 1)
			go func() {
				_, err := rc.Read(buf)
				done <- err
			}()
			for _, d := range tt.advance {
				h.clock.Advance(d)
			}
			if err := <-done; !errors.Is(err, tt.want) {
				t.Fatalf("read = %v, want %v", err, tt.want)
			}
			if fetchCtx.Err() == nil {
				t.Fatal("the download context was not cancelled")
			}
		})
	}
}

func TestFetchMediaPreconditions(t *testing.T) {
	h := newHarness(t, newMock(false))
	h.start(0)
	if _, err := h.e.FetchMedia(context.Background(), media(t, 1), engine.MediaLimits{}); !errors.Is(err, engine.ErrNotConnected) {
		t.Fatalf("FetchMedia unpaired = %v", err)
	}
	if _, err := h.e.FetchMedia(context.Background(), engine.Media{}, engine.MediaLimits{}); !errors.Is(err, engine.ErrInvalidMedia) {
		t.Fatalf("FetchMedia with a zero descriptor = %v", err)
	}
	c := connectedHarness(t)
	c.c.mu.Lock()
	c.c.fetchFn = func(context.Context, engine.Media) (io.ReadCloser, error) { return nil, nil }
	c.c.mu.Unlock()
	if _, err := c.e.FetchMedia(context.Background(), media(t, 1), engine.MediaLimits{}); !errors.Is(err, engine.ErrInvalidMedia) {
		t.Fatalf("FetchMedia with a nil body = %v", err)
	}
	c.c.mu.Lock()
	c.c.fetchFn = func(context.Context, engine.Media) (io.ReadCloser, error) { return nil, errors.New("http 404") }
	c.c.mu.Unlock()
	if _, err := c.e.FetchMedia(context.Background(), media(t, 1), engine.MediaLimits{}); err == nil {
		t.Fatal("a client error was swallowed")
	}
}

func TestFetchMediaDeadlineBoundsOpening(t *testing.T) {
	h := connectedHarness(t)
	release := make(chan struct{})
	body := newBlockingBody(nil)
	h.c.mu.Lock()
	h.c.fetchFn = func(context.Context, engine.Media) (io.ReadCloser, error) {
		<-release
		return body, nil
	}
	h.c.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		_, err := h.e.FetchMedia(context.Background(), media(t, 3), engine.MediaLimits{Deadline: 5 * time.Second})
		done <- err
	}()
	h.clock.WaitTimer(t, 5*time.Second)
	h.clock.Advance(5 * time.Second)
	select {
	case err := <-done:
		if !errors.Is(err, engine.ErrMediaDeadline) {
			t.Fatalf("FetchMedia = %v, want ErrMediaDeadline", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("FetchMedia stayed blocked past its deadline while the download was opening")
	}
	close(release)
	select {
	case <-body.closed:
	case <-time.After(10 * time.Second):
		t.Fatal("a body that opened after the deadline was not closed")
	}
}

func TestFetchMediaCallerCancelsWhileOpening(t *testing.T) {
	h := connectedHarness(t)
	h.c.mu.Lock()
	h.c.fetchFn = func(ctx context.Context, _ engine.Media) (io.ReadCloser, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	h.c.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := h.e.FetchMedia(ctx, media(t, 3), engine.MediaLimits{})
		done <- err
	}()
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("FetchMedia = %v, want context.Canceled", err)
	}
}
