package rpc

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

func (s *service) Connect(context.Context, *runnerv1.ConnectRequest) (*runnerv1.ConnectResponse, error) {
	err := s.opts.Engine.Connect()
	st := s.status()
	if err := s.controlError(err, st); err != nil {
		return nil, err
	}
	return &runnerv1.ConnectResponse{Status: st}, nil
}

func (s *service) Reconnect(context.Context, *runnerv1.ReconnectRequest) (*runnerv1.ReconnectResponse, error) {
	err := s.opts.Engine.Reconnect()
	st := s.status()
	if err := s.controlError(err, st); err != nil {
		return nil, err
	}
	return &runnerv1.ReconnectResponse{Status: st}, nil
}

func (s *service) Logout(ctx context.Context, _ *runnerv1.LogoutRequest) (*runnerv1.LogoutResponse, error) {
	err := s.opts.Engine.Logout(ctx)
	st := s.status()
	if err := s.controlError(err, st); err != nil {
		return nil, err
	}
	return &runnerv1.LogoutResponse{Status: st}, nil
}

func (s *service) GetState(context.Context, *runnerv1.GetStateRequest) (*runnerv1.GetStateResponse, error) {
	return &runnerv1.GetStateResponse{Status: s.status()}, nil
}

func (s *service) controlError(err error, st *runnerv1.EngineStatus) error {
	code, msg := controlCode(err)
	if code == codes.OK {
		return nil
	}
	out := status.New(code, msg)
	if detailed, derr := out.WithDetails(st); derr == nil {
		out = detailed
	}
	return out.Err()
}

func controlCode(err error) (codes.Code, string) {
	switch {
	case err == nil, errors.Is(err, engine.ErrAlreadyConnected):
		return codes.OK, ""
	case errors.Is(err, engine.ErrNotPaired):
		return codes.FailedPrecondition, "no session is paired"
	case errors.Is(err, engine.ErrOwnerMismatch):
		return codes.FailedPrecondition, "the session does not belong to the account"
	case errors.Is(err, engine.ErrLoggedOut):
		return codes.FailedPrecondition, "the session was logged out"
	case errors.Is(err, engine.ErrPairingInProgress), errors.Is(err, engine.ErrPairingNotAllowed):
		return codes.FailedPrecondition, "not possible in the current state"
	case errors.Is(err, engine.ErrNotStarted):
		return codes.Unavailable, MessageStarting
	case errors.Is(err, engine.ErrStopped):
		return codes.Unavailable, MessageNotRunning
	case errors.Is(err, context.DeadlineExceeded):
		return codes.DeadlineExceeded, "deadline exceeded"
	case errors.Is(err, context.Canceled):
		return codes.Canceled, "cancelled"
	}
	return codes.Internal, "internal error"
}
