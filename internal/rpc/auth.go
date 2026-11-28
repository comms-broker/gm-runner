package rpc

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/comms-broker/gm-runner/internal/safego"
)

const healthPrefix = "/grpc.health.v1.Health/"

var (
	errUnauthenticated = status.Error(codes.Unauthenticated, "missing or invalid credentials")
	errInternal        = status.Error(codes.Internal, "internal error")
)

type authenticator struct{ want [sha256.Size]byte }

func newAuthenticator(token string) authenticator {
	return authenticator{want: sha256.Sum256([]byte(token))}
}

func (a authenticator) check(ctx context.Context, fullMethod string) error {
	if strings.HasPrefix(fullMethod, healthPrefix) {
		return nil
	}
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get("authorization")
	if len(values) != 1 {
		return errUnauthenticated
	}
	scheme, token, ok := strings.Cut(values[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return errUnauthenticated
	}
	got := sha256.Sum256([]byte(token))
	if subtle.ConstantTimeCompare(got[:], a.want[:]) != 1 {
		return errUnauthenticated
	}
	return nil
}

func (a authenticator) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if err := a.check(ctx, info.FullMethod); err != nil {
		return nil, err
	}
	return handler(ctx, req)
}

func (a authenticator) stream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if err := a.check(ss.Context(), info.FullMethod); err != nil {
		return err
	}
	return handler(srv, ss)
}

func recoverUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	var (
		resp any
		err  error
	)
	if perr := safego.Call("rpc"+info.FullMethod, func() error {
		resp, err = handler(ctx, req)
		return nil
	}); perr != nil {
		return nil, errInternal
	}
	return resp, err
}

func recoverStream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	var err error
	if perr := safego.Call("rpc"+info.FullMethod, func() error {
		err = handler(srv, ss)
		return nil
	}); perr != nil {
		return errInternal
	}
	return err
}
