package rpc

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"log/slog"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const MediaChunkBytes = 64 << 10

var (
	errMediaTooLarge = status.Error(codes.ResourceExhausted, "the attachment exceeds the size limit")
	errMediaMismatch = status.Error(codes.DataLoss, "the attachment does not match its descriptor")
	errMediaBusy     = status.Error(codes.ResourceExhausted, "another attachment fetch is running")
	errDraining      = status.Error(codes.Unavailable, "the runner is shutting down")
)

func kindMatches(want runnerv1.MediaKind, got engine.MediaKind) bool {
	switch want {
	case runnerv1.MediaKind_MEDIA_KIND_IMAGE, runnerv1.MediaKind_MEDIA_KIND_STICKER:
		return got == engine.MediaImage
	case runnerv1.MediaKind_MEDIA_KIND_VIDEO:
		return got == engine.MediaVideo
	case runnerv1.MediaKind_MEDIA_KIND_AUDIO:
		return got == engine.MediaAudio
	case runnerv1.MediaKind_MEDIA_KIND_DOCUMENT:
		return got == engine.MediaFile || got == engine.MediaUnknown
	}
	return false
}

func (s *service) FetchMedia(req *runnerv1.FetchMediaRequest, stream grpc.ServerStreamingServer[runnerv1.FetchMediaResponse]) error {
	m, err := engine.ParseMedia(req.GetDescriptor_())
	if err != nil {
		return status.Error(codes.InvalidArgument, "the descriptor is invalid")
	}
	if !kindMatches(req.GetKind(), m.Kind()) {
		return status.Error(codes.InvalidArgument, "the descriptor names another media kind")
	}
	if req.GetDeclaredBytes() != uint64(m.Size()) { //nolint:gosec // ParseMedia bounds Size to [0, MaxMediaSize]
		return status.Error(codes.InvalidArgument, "the descriptor names another length")
	}
	limit := s.opts.MediaMaxBytes
	if mb := req.GetMaxBytes(); mb > 0 && mb < uint64(limit) { //nolint:gosec // MediaMaxBytes is positive
		limit = int64(mb) //nolint:gosec // mb is below limit, an int64
	}
	if m.Size() > limit {
		return errMediaTooLarge
	}
	if !s.fetching.enter() {
		return errMediaBusy
	}
	defer s.fetching.leave()
	ctx := stream.Context()
	body, err := s.opts.Engine.FetchMedia(ctx, m, engine.MediaLimits{MaxBytes: limit})
	if err != nil {
		return s.mediaError(ctx, err)
	}
	closer := &onceCloser{body: body}
	defer closer.Close()
	stop := context.AfterFunc(ctx, closer.Close)
	defer stop()
	stopOnDrain := context.AfterFunc(s.stopping, closer.Close)
	defer stopOnDrain()
	err = s.streamMedia(stream, closer, m, limit)
	if err != nil {
		s.opts.Logger.Info("media fetch ended", slog.String("event", "fetch_media"), slog.String("code", status.Code(err).String()))
	}
	return err
}

func (s *service) streamMedia(stream grpc.ServerStreamingServer[runnerv1.FetchMediaResponse], body io.Reader, m engine.Media, limit int64) error {
	ctx := stream.Context()
	header := &runnerv1.FetchMediaHeader{Size: uint64(m.Size()), DeclaredType: m.MimeType()} //nolint:gosec // ParseMedia bounds Size to [0, MaxMediaSize]
	if err := stream.Send(&runnerv1.FetchMediaResponse{Part: &runnerv1.FetchMediaResponse_Header{Header: header}}); err != nil {
		return streamError(ctx, err)
	}
	sum := sha256.New()
	var total int64
	for {
		buf := make([]byte, MediaChunkBytes)
		n, rerr := fill(body, buf)
		if n > 0 {
			total += int64(n)
			switch {
			case total > limit:
				return errMediaTooLarge
			case m.Size() > 0 && total > m.Size():
				return errMediaMismatch
			}
			sum.Write(buf[:n])
			if err := stream.Send(&runnerv1.FetchMediaResponse{Part: &runnerv1.FetchMediaResponse_Chunk{Chunk: buf[:n]}}); err != nil {
				return streamError(ctx, err)
			}
		}
		switch {
		case rerr == io.EOF: //nolint:errorlint // only an unwrapped io.EOF ends a body; wrapped ones are truncations
			if m.Size() > 0 && total != m.Size() {
				return errMediaMismatch
			}
			trailer := &runnerv1.FetchMediaTrailer{Sha256: sum.Sum(nil)}
			if err := stream.Send(&runnerv1.FetchMediaResponse{Part: &runnerv1.FetchMediaResponse_Trailer{Trailer: trailer}}); err != nil {
				return streamError(ctx, err)
			}
			return nil
		case rerr != nil:
			return s.mediaError(ctx, rerr)
		}
	}
}

func fill(r io.Reader, buf []byte) (int, error) {
	n := 0
	for n < len(buf) {
		m, err := r.Read(buf[n:])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

func streamError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return status.FromContextError(ctxErr).Err()
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Unavailable, "the media stream broke")
}

func (s *service) mediaError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return status.FromContextError(ctxErr).Err()
	}
	if s.stopping.Err() != nil {
		return errDraining
	}
	for _, gone := range s.opts.MediaGone {
		if errors.Is(err, gone) {
			return status.Error(codes.NotFound, "the attachment is gone")
		}
	}
	if s.opts.MediaCorrupt != nil && s.opts.MediaCorrupt(err) {
		return status.Error(codes.DataLoss, "the attachment failed its integrity check")
	}
	switch {
	case errors.Is(err, engine.ErrNotPaired), errors.Is(err, engine.ErrNotConnected):
		return status.Error(codes.FailedPrecondition, "no connected session can fetch the attachment")
	case errors.Is(err, engine.ErrInvalidMedia):
		return status.Error(codes.InvalidArgument, "the descriptor is invalid")
	case errors.Is(err, engine.ErrMediaTooLarge):
		return errMediaTooLarge
	case errors.Is(err, engine.ErrNotStarted):
		return status.Error(codes.Unavailable, MessageStarting)
	case errors.Is(err, engine.ErrStopped):
		return status.Error(codes.Unavailable, MessageNotRunning)
	}
	return status.Error(codes.Unavailable, "the attachment download failed, retry later")
}

type onceCloser struct {
	body io.ReadCloser
	once sync.Once
}

func (c *onceCloser) Read(p []byte) (int, error) { return c.body.Read(p) }

func (c *onceCloser) Close() { c.once.Do(func() { _ = c.body.Close() }) }
