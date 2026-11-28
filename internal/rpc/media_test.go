package rpc_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/rpc"
)

var (
	errGone    = errors.New("media gone")
	errCorrupt = errors.New("message authentication failed")
)

type trackedBody struct {
	r      io.Reader
	closed atomic.Bool
	done   chan struct{}
	once   sync.Once
}

func newBody(r io.Reader) *trackedBody { return &trackedBody{r: r, done: make(chan struct{})} }

func (b *trackedBody) Read(p []byte) (int, error) {
	if b.closed.Load() {
		return 0, errors.New("read after close")
	}
	return b.r.Read(p)
}

func (b *trackedBody) Close() error {
	b.closed.Store(true)
	b.once.Do(func() { close(b.done) })
	return nil
}

type endless struct{}

func (endless) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 'x'
	}
	return len(p), nil
}

type blocking struct{ done <-chan struct{} }

func (b blocking) Read([]byte) (int, error) {
	<-b.done
	return 0, io.ErrClosedPipe
}

type failing struct {
	data []byte
	err  error
}

func (f *failing) Read(p []byte) (int, error) {
	if len(f.data) == 0 {
		return 0, f.err
	}
	n := copy(p, f.data)
	f.data = f.data[n:]
	return n, nil
}

func descriptor(t *testing.T, kind engine.MediaKind, size int64) []byte {
	t.Helper()
	m, err := engine.NewMedia("media-id-1", bytes.Repeat([]byte{7}, engine.MediaKeySize), "image/jpeg", size, kind)
	if err != nil {
		t.Fatal(err)
	}
	b, err := m.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mediaRequest(t *testing.T, size int64) *runnerv1.FetchMediaRequest {
	return &runnerv1.FetchMediaRequest{MessageId: "m1", Chat: testChat, Kind: runnerv1.MediaKind_MEDIA_KIND_IMAGE, DeclaredBytes: uint64(size), Descriptor_: descriptor(t, engine.MediaImage, size)}
}

type mediaResult struct {
	header  *runnerv1.FetchMediaHeader
	chunks  [][]byte
	trailer *runnerv1.FetchMediaTrailer
	err     error
}

func fetchAll(stream grpc.ServerStreamingClient[runnerv1.FetchMediaResponse]) mediaResult {
	var r mediaResult
	for {
		part, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return r
		}
		if err != nil {
			r.err = err
			return r
		}
		switch {
		case part.GetHeader() != nil:
			r.header = part.GetHeader()
		case part.GetTrailer() != nil:
			r.trailer = part.GetTrailer()
		default:
			r.chunks = append(r.chunks, part.GetChunk())
		}
	}
}

func TestFetchMediaStreamsTheBody(t *testing.T) {
	h := newHarness(t, func(o *rpc.Options) { o.MediaMaxBytes = 1 << 20 })
	const size = 200<<10 + 17
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i * 31)
	}
	body := newBody(bytes.NewReader(data))
	var gotMedia engine.Media
	h.eng.fetch = func(_ context.Context, m engine.Media, _ engine.MediaLimits) (io.ReadCloser, error) {
		gotMedia = m
		return body, nil
	}
	stream, err := h.client.FetchMedia(testCtx(t), mediaRequest(t, size))
	if err != nil {
		t.Fatal(err)
	}
	r := fetchAll(stream)
	if r.err != nil {
		t.Fatal(r.err)
	}
	if r.header.GetSize() != size || r.header.GetDeclaredType() != "image/jpeg" {
		t.Fatalf("header = %v", r.header)
	}
	var joined []byte
	for _, c := range r.chunks {
		if len(c) == 0 || len(c) > rpc.MediaChunkBytes {
			t.Fatalf("chunk of %d bytes", len(c))
		}
		joined = append(joined, c...)
	}
	sum := sha256.Sum256(data)
	if !bytes.Equal(joined, data) || !bytes.Equal(r.trailer.GetSha256(), sum[:]) {
		t.Fatal("body or digest differs")
	}
	if gotMedia.ID() != "media-id-1" || gotMedia.Size() != size {
		t.Fatalf("media = %v", gotMedia)
	}
	if h.eng.limits[0].MaxBytes != 1<<20 {
		t.Fatalf("limits = %+v", h.eng.limits[0])
	}
	eventually(t, "the body to be closed", body.closed.Load)
}

func TestFetchMediaEmptyBody(t *testing.T) {
	h := newHarness(t, nil)
	body := newBody(bytes.NewReader(nil))
	h.eng.fetch = func(context.Context, engine.Media, engine.MediaLimits) (io.ReadCloser, error) { return body, nil }
	stream, err := h.client.FetchMedia(testCtx(t), mediaRequest(t, 0))
	if err != nil {
		t.Fatal(err)
	}
	r := fetchAll(stream)
	empty := sha256.Sum256(nil)
	if r.err != nil || len(r.chunks) != 0 || !bytes.Equal(r.trailer.GetSha256(), empty[:]) {
		t.Fatalf("result = %+v", r)
	}
	eventually(t, "the body to be closed", body.closed.Load)
}

func TestFetchMediaRequestChecks(t *testing.T) {
	h := newHarness(t, func(o *rpc.Options) { o.MediaMaxBytes = 1000 })
	h.eng.fetch = func(context.Context, engine.Media, engine.MediaLimits) (io.ReadCloser, error) {
		return nil, errors.New("must not be called")
	}
	cases := map[string]struct {
		mutate func(*runnerv1.FetchMediaRequest)
		code   codes.Code
	}{
		"bad descriptor":   {func(r *runnerv1.FetchMediaRequest) { r.Descriptor_ = []byte{9, 9, 9} }, codes.InvalidArgument},
		"no descriptor":    {func(r *runnerv1.FetchMediaRequest) { r.Descriptor_ = nil }, codes.InvalidArgument},
		"corrupted key":    {func(r *runnerv1.FetchMediaRequest) { r.Descriptor_[len(r.Descriptor_)-9] ^= 0x01 }, codes.InvalidArgument},
		"corrupted check":  {func(r *runnerv1.FetchMediaRequest) { r.Descriptor_[len(r.Descriptor_)-1] ^= 0x01 }, codes.InvalidArgument},
		"other kind":       {func(r *runnerv1.FetchMediaRequest) { r.Kind = runnerv1.MediaKind_MEDIA_KIND_VIDEO }, codes.InvalidArgument},
		"unspecified kind": {func(r *runnerv1.FetchMediaRequest) { r.Kind = runnerv1.MediaKind_MEDIA_KIND_UNSPECIFIED }, codes.InvalidArgument},
		"other length":     {func(r *runnerv1.FetchMediaRequest) { r.DeclaredBytes = 99 }, codes.InvalidArgument},
		"past max_bytes":   {func(r *runnerv1.FetchMediaRequest) { r.MaxBytes = 499 }, codes.ResourceExhausted},
		"past the server cap": {func(r *runnerv1.FetchMediaRequest) {
			r.DeclaredBytes, r.Descriptor_ = 1001, descriptor(t, engine.MediaImage, 1001)
		}, codes.ResourceExhausted},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			req := mediaRequest(t, 500)
			tc.mutate(req)
			stream, err := h.client.FetchMedia(testCtx(t), req)
			if err != nil {
				t.Fatal(err)
			}
			if r := fetchAll(stream); status.Code(r.err) != tc.code {
				t.Fatalf("code = %v", r.err)
			}
		})
	}
	if len(h.eng.limits) != 0 {
		t.Fatal("the engine was asked")
	}
}

func TestFetchMediaKinds(t *testing.T) {
	h := newHarness(t, nil)
	h.eng.fetch = func(context.Context, engine.Media, engine.MediaLimits) (io.ReadCloser, error) {
		return newBody(bytes.NewReader([]byte("abc"))), nil
	}
	cases := []struct {
		want runnerv1.MediaKind
		got  engine.MediaKind
		ok   bool
	}{
		{runnerv1.MediaKind_MEDIA_KIND_IMAGE, engine.MediaImage, true},
		{runnerv1.MediaKind_MEDIA_KIND_STICKER, engine.MediaImage, true},
		{runnerv1.MediaKind_MEDIA_KIND_VIDEO, engine.MediaVideo, true},
		{runnerv1.MediaKind_MEDIA_KIND_AUDIO, engine.MediaAudio, true},
		{runnerv1.MediaKind_MEDIA_KIND_DOCUMENT, engine.MediaFile, true},
		{runnerv1.MediaKind_MEDIA_KIND_DOCUMENT, engine.MediaUnknown, true},
		{runnerv1.MediaKind_MEDIA_KIND_AUDIO, engine.MediaVideo, false},
		{runnerv1.MediaKind_MEDIA_KIND_IMAGE, engine.MediaFile, false},
	}
	for _, tc := range cases {
		req := &runnerv1.FetchMediaRequest{Kind: tc.want, DeclaredBytes: 3, Descriptor_: descriptor(t, tc.got, 3)}
		stream, err := h.client.FetchMedia(testCtx(t), req)
		if err != nil {
			t.Fatal(err)
		}
		r := fetchAll(stream)
		if (r.err == nil) != tc.ok {
			t.Errorf("%v with %v: %v", tc.want, tc.got, r.err)
		}
	}
}

func TestFetchMediaErrors(t *testing.T) {
	cases := []struct {
		name string
		err  error
		code codes.Code
	}{
		{"gone", errGone, codes.NotFound},
		{"not paired", engine.ErrNotPaired, codes.FailedPrecondition},
		{"not connected", engine.ErrNotConnected, codes.FailedPrecondition},
		{"invalid", engine.ErrInvalidMedia, codes.InvalidArgument},
		{"too large", engine.ErrMediaTooLarge, codes.ResourceExhausted},
		{"deadline", engine.ErrMediaDeadline, codes.Unavailable},
		{"stalled", engine.ErrMediaStalled, codes.Unavailable},
		{"ctx deadline", context.DeadlineExceeded, codes.Unavailable},
		{"stopped", engine.ErrStopped, codes.Unavailable},
		{"corrupt", fmt.Errorf("failed to decrypt chunk #1: %w", errCorrupt), codes.DataLoss},
		{"other", errors.New("COOKIESECRET in a library error"), codes.Unavailable},
	}
	h := newHarness(t, func(o *rpc.Options) {
		o.MediaGone = []error{errGone}
		o.MediaCorrupt = func(err error) bool { return errors.Is(err, errCorrupt) }
	})
	for _, tc := range cases {
		t.Run("open/"+tc.name, func(t *testing.T) {
			h.eng.mu.Lock()
			h.eng.fetch = func(context.Context, engine.Media, engine.MediaLimits) (io.ReadCloser, error) { return nil, tc.err }
			h.eng.mu.Unlock()
			stream, err := h.client.FetchMedia(testCtx(t), mediaRequest(t, 10))
			if err != nil {
				t.Fatal(err)
			}
			r := fetchAll(stream)
			if status.Code(r.err) != tc.code || r.header != nil {
				t.Fatalf("result = %+v", r)
			}
			assertNoSecrets(t, h, r.err)
		})
		t.Run("read/"+tc.name, func(t *testing.T) {
			body := newBody(&failing{data: []byte("0123456789"), err: tc.err})
			h.eng.mu.Lock()
			h.eng.fetch = func(context.Context, engine.Media, engine.MediaLimits) (io.ReadCloser, error) { return body, nil }
			h.eng.mu.Unlock()
			stream, err := h.client.FetchMedia(testCtx(t), mediaRequest(t, 20))
			if err != nil {
				t.Fatal(err)
			}
			r := fetchAll(stream)
			if status.Code(r.err) != tc.code || r.header == nil || r.trailer != nil {
				t.Fatalf("result = %+v", r)
			}
			eventually(t, "the body to be closed", body.closed.Load)
			assertNoSecrets(t, h, r.err)
		})
	}
}

func TestFetchMediaCutsPastTheLimit(t *testing.T) {
	h := newHarness(t, func(o *rpc.Options) { o.MediaMaxBytes = 300 << 10 })
	body := newBody(endless{})
	h.eng.fetch = func(context.Context, engine.Media, engine.MediaLimits) (io.ReadCloser, error) { return body, nil }
	req := mediaRequest(t, 0)
	req.MaxBytes = 150 << 10
	stream, err := h.client.FetchMedia(testCtx(t), req)
	if err != nil {
		t.Fatal(err)
	}
	r := fetchAll(stream)
	if status.Code(r.err) != codes.ResourceExhausted || r.trailer != nil {
		t.Fatalf("result = %v", r.err)
	}
	total := 0
	for _, c := range r.chunks {
		total += len(c)
	}
	if total > 150<<10 {
		t.Fatalf("streamed %d bytes past the limit", total)
	}
	if h.eng.limits[0].MaxBytes != 150<<10 {
		t.Fatalf("limits = %+v", h.eng.limits[0])
	}
	eventually(t, "the body to be closed", body.closed.Load)
}

func TestFetchMediaSlowClientCancels(t *testing.T) {
	h := newHarness(t, nil)
	body := newBody(endless{})
	h.eng.fetch = func(context.Context, engine.Media, engine.MediaLimits) (io.ReadCloser, error) { return body, nil }
	ctx, cancel := context.WithCancel(testCtx(t))
	stream, err := h.client.FetchMedia(ctx, mediaRequest(t, 50<<20))
	if err != nil {
		t.Fatal(err)
	}
	if part, err := stream.Recv(); err != nil || part.GetHeader() == nil {
		t.Fatalf("header = %v, %v", part, err)
	}
	time.Sleep(100 * time.Millisecond)
	cancel()
	select {
	case <-body.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the body was not closed after the client went away")
	}
}

func TestFetchMediaBlockedReadIsClosedOnCancel(t *testing.T) {
	h := newHarness(t, nil)
	body := newBody(nil)
	body.r = blocking{done: body.done}
	h.eng.fetch = func(context.Context, engine.Media, engine.MediaLimits) (io.ReadCloser, error) { return body, nil }
	ctx, cancel := context.WithCancel(testCtx(t))
	stream, err := h.client.FetchMedia(ctx, mediaRequest(t, 10))
	if err != nil {
		t.Fatal(err)
	}
	if part, err := stream.Recv(); err != nil || part.GetHeader() == nil {
		t.Fatalf("header = %v, %v", part, err)
	}
	cancel()
	eventually(t, "the blocked body to be closed", body.closed.Load)
}

func TestFetchMediaPanicIsInternal(t *testing.T) {
	h := newHarness(t, nil)
	h.eng.fetch = func(context.Context, engine.Media, engine.MediaLimits) (io.ReadCloser, error) { panic("library bug") }
	stream, err := h.client.FetchMedia(testCtx(t), mediaRequest(t, 10))
	if err != nil {
		t.Fatal(err)
	}
	r := fetchAll(stream)
	if st, _ := status.FromError(r.err); st.Code() != codes.Internal || st.Message() != "internal error" {
		t.Fatalf("err = %v", r.err)
	}
}

type wrappedEOF struct{}

func (wrappedEOF) Error() string { return "failed to read chunk #2: EOF" }
func (wrappedEOF) Unwrap() error { return io.EOF }

func TestFetchMediaRefusesABodyThatDoesNotMatchTheDescriptor(t *testing.T) {
	cases := []struct {
		name string
		body io.Reader
		code codes.Code
	}{
		{"short with a clean end", bytes.NewReader([]byte("0123456789")), codes.DataLoss},
		{"long", bytes.NewReader(bytes.Repeat([]byte("x"), 21)), codes.DataLoss},
		{"endless", endless{}, codes.DataLoss},
		{"wrapped EOF", &failing{data: []byte("0123456789"), err: wrappedEOF{}}, codes.Unavailable},
		{"unexpected EOF", &failing{data: []byte("0123456789"), err: io.ErrUnexpectedEOF}, codes.Unavailable},
		{"unexpected EOF before any byte", &failing{err: io.ErrUnexpectedEOF}, codes.Unavailable},
	}
	h := newHarness(t, nil)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := newBody(tc.body)
			h.eng.mu.Lock()
			h.eng.fetch = func(context.Context, engine.Media, engine.MediaLimits) (io.ReadCloser, error) { return body, nil }
			h.eng.mu.Unlock()
			stream, err := h.client.FetchMedia(testCtx(t), mediaRequest(t, 20))
			if err != nil {
				t.Fatal(err)
			}
			r := fetchAll(stream)
			if status.Code(r.err) != tc.code || r.trailer != nil {
				t.Fatalf("result = %+v", r)
			}
			total := 0
			for _, c := range r.chunks {
				total += len(c)
			}
			if total > 20 {
				t.Fatalf("streamed %d bytes for a 20-byte descriptor", total)
			}
			eventually(t, "the body to be closed", body.closed.Load)
		})
	}
}

func TestFetchMediaUnknownSizeStreamsToTheEnd(t *testing.T) {
	h := newHarness(t, nil)
	body := newBody(bytes.NewReader([]byte("0123456789")))
	h.eng.fetch = func(context.Context, engine.Media, engine.MediaLimits) (io.ReadCloser, error) { return body, nil }
	stream, err := h.client.FetchMedia(testCtx(t), mediaRequest(t, 0))
	if err != nil {
		t.Fatal(err)
	}
	r := fetchAll(stream)
	sum := sha256.Sum256([]byte("0123456789"))
	if r.err != nil || r.header.GetSize() != 0 || !bytes.Equal(r.trailer.GetSha256(), sum[:]) {
		t.Fatalf("result = %+v", r)
	}
}

func TestFetchMediaOneAtATime(t *testing.T) {
	h := newHarness(t, nil)
	first := newBody(nil)
	first.r = blocking{done: first.done}
	var calls atomic.Int32
	h.eng.fetch = func(context.Context, engine.Media, engine.MediaLimits) (io.ReadCloser, error) {
		if calls.Add(1) == 1 {
			return first, nil
		}
		return newBody(bytes.NewReader([]byte("0123456789"))), nil
	}
	ctx, cancel := context.WithCancel(testCtx(t))
	stream, err := h.client.FetchMedia(ctx, mediaRequest(t, 10))
	if err != nil {
		t.Fatal(err)
	}
	if part, err := stream.Recv(); err != nil || part.GetHeader() == nil {
		t.Fatalf("header = %v, %v", part, err)
	}
	second, err := h.client.FetchMedia(testCtx(t), mediaRequest(t, 10))
	if err != nil {
		t.Fatal(err)
	}
	if r := fetchAll(second); status.Code(r.err) != codes.ResourceExhausted || r.header != nil {
		t.Fatalf("second = %+v", r)
	}
	if calls.Load() != 1 {
		t.Fatal("the engine was asked for a second fetch")
	}
	cancel()
	eventually(t, "the first body to be closed", first.closed.Load)
	var r mediaResult
	eventually(t, "a new fetch", func() bool {
		s, err := h.client.FetchMedia(testCtx(t), mediaRequest(t, 10))
		if err != nil {
			return false
		}
		r = fetchAll(s)
		return status.Code(r.err) != codes.ResourceExhausted
	})
	if r.err != nil || r.trailer == nil {
		t.Fatalf("third = %+v", r)
	}
}
