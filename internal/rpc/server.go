// Package rpc serves runner.v1.RunnerService and grpc.health.v1.Health over plain gRPC.
package rpc

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"

	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const (
	MaxRecvMsgBytes             = 4 << 20
	MaxSendMsgBytes             = 4 << 20
	MaxHeaderListBytes          = 16 << 10
	DefaultMaxConcurrentStreams = 32
	DefaultQRLifetime           = 30 * time.Second
	DefaultEmojiLifetime        = engine.PairTimeout
	DefaultPairTimeout          = engine.PairTimeout + 30*time.Second
	DefaultDrainGrace           = 10 * time.Second
	MessageStarting             = "the runner is starting, retry shortly"
	MessageNotRunning           = "the engine is not running"
)

type Options struct {
	Engine               Engine
	Pairing              *Pairing
	Token                string
	ExpectedNumber       string
	Version              VersionInfo
	Budget               Budget
	Metrics              Metrics
	Observer             PairObserver
	Logger               *slog.Logger
	MediaMaxBytes        int64
	MediaGone            []error
	MediaCorrupt         func(error) bool
	QRLifetime           time.Duration
	EmojiLifetime        time.Duration
	PairTimeout          time.Duration
	MaxConcurrentStreams uint32
	DrainGrace           time.Duration
	Now                  func() time.Time
	ServerOptions        []grpc.ServerOption
}

type Server struct {
	grpc   *grpc.Server
	health *health.Server
	drain  context.CancelFunc
	grace  time.Duration
}

func New(o Options) (*Server, error) {
	svc, err := newService(o)
	if err != nil {
		return nil, err
	}
	streams := o.MaxConcurrentStreams
	if streams == 0 {
		streams = DefaultMaxConcurrentStreams
	}
	auth := newAuthenticator(o.Token)
	opts := append([]grpc.ServerOption{
		grpc.MaxRecvMsgSize(MaxRecvMsgBytes),
		grpc.MaxSendMsgSize(MaxSendMsgBytes),
		grpc.MaxHeaderListSize(MaxHeaderListBytes),
		grpc.MaxConcurrentStreams(streams),
		grpc.ConnectionTimeout(10 * time.Second),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 20 * time.Second, PermitWithoutStream: true}),
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionIdle: 15 * time.Minute, Time: time.Minute, Timeout: 20 * time.Second}),
		grpc.ChainUnaryInterceptor(recoverUnary, auth.unary),
		grpc.ChainStreamInterceptor(recoverStream, auth.stream),
	}, o.ServerOptions...)
	gs := grpc.NewServer(opts...)
	runnerv1.RegisterRunnerServiceServer(gs, svc)
	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	hs.SetServingStatus(runnerv1.RunnerService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(gs, drainingHealth{Server: hs, drain: svc.stopping})
	return &Server{grpc: gs, health: hs, drain: svc.stopDrain, grace: svc.opts.DrainGrace}, nil
}

func (s *Server) Serve(l net.Listener) error {
	err := s.grpc.Serve(l)
	if errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	return err
}

func (s *Server) Shutdown(ctx context.Context) {
	s.health.Shutdown()
	s.drain()
	ctx, cancel := context.WithTimeout(ctx, s.grace)
	defer cancel()
	done := make(chan struct{})
	go func() {
		s.grpc.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		s.grpc.Stop()
		<-done
	}
}

type drainingHealth struct {
	*health.Server
	drain context.Context
}

func (h drainingHealth) Watch(req *healthpb.HealthCheckRequest, stream grpc.ServerStreamingServer[healthpb.HealthCheckResponse]) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	stop := context.AfterFunc(h.drain, cancel)
	defer stop()
	err := h.Server.Watch(req, drainingStream{ServerStreamingServer: stream, ctx: ctx})
	if h.drain.Err() != nil {
		return errDraining
	}
	return err
}

type drainingStream struct {
	grpc.ServerStreamingServer[healthpb.HealthCheckResponse]
	ctx context.Context
}

func (s drainingStream) Context() context.Context { return s.ctx }

func newService(o Options) (*service, error) {
	switch {
	case o.Engine == nil:
		return nil, errors.New("rpc: Options.Engine is required")
	case o.Pairing == nil:
		return nil, errors.New("rpc: Options.Pairing is required")
	case o.Token == "":
		return nil, errors.New("rpc: Options.Token is required")
	}
	number := strings.TrimPrefix(o.ExpectedNumber, "+")
	self, err := engine.ParticipantFromPhone("+" + number)
	if err != nil {
		return nil, errors.New("rpc: Options.ExpectedNumber is not E.164")
	}
	if o.Metrics == nil {
		o.Metrics = nopMetrics{}
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.MediaMaxBytes <= 0 {
		o.MediaMaxBytes = engine.DefaultMediaMaxBytes
	}
	if o.QRLifetime <= 0 {
		o.QRLifetime = DefaultQRLifetime
	}
	if o.EmojiLifetime <= 0 {
		o.EmojiLifetime = DefaultEmojiLifetime
	}
	if o.PairTimeout <= 0 {
		o.PairTimeout = DefaultPairTimeout
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.DrainGrace <= 0 {
		o.DrainGrace = DefaultDrainGrace
	}
	drain, stop := context.WithCancel(context.Background())
	return &service{opts: o, number: number, self: self.String(), stopping: drain, stopDrain: stop}, nil
}

type service struct {
	runnerv1.UnimplementedRunnerServiceServer
	opts      Options
	number    string
	self      string
	sending   gate
	fetching  gate
	stopping  context.Context
	stopDrain context.CancelFunc
}

func (s *service) status() *runnerv1.EngineStatus {
	return statusProto(s.opts.Engine.Status(), s.opts.Engine.Pending())
}

func (s *service) Version(context.Context, *runnerv1.VersionRequest) (*runnerv1.VersionResponse, error) {
	return s.opts.Version.Response(), nil
}

func (s *service) RequestHistory(context.Context, *runnerv1.RequestHistoryRequest) (*runnerv1.RequestHistoryResponse, error) {
	return &runnerv1.RequestHistoryResponse{Status: runnerv1.HistoryRequestStatus_HISTORY_REQUEST_STATUS_UNSUPPORTED}, nil
}
