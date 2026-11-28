package rpc

import (
	"context"
	"io"
	"math"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

type Engine interface {
	Status() StatusView
	Pending() int
	PairQR(ctx context.Context) (payload string, err error)
	PairGoogle(ctx context.Context, cookies map[string]string) (emoji string, err error)
	CancelPair()
	Connect() error
	Reconnect() error
	Logout(ctx context.Context) error
	Send(ctx context.Context, req engine.SendRequest) (engine.Sent, error)
	FetchMedia(ctx context.Context, m engine.Media, limits engine.MediaLimits) (io.ReadCloser, error)
}

type StatusView struct {
	State    engine.State
	Reason   engine.Reason
	Paired   bool
	Identity string
	Since    time.Time
}

type Budget interface {
	Reserve(now time.Time) (ok bool, retryAt time.Time)
	Refund(now time.Time)
}

type PairObserver interface {
	PairingIssued(expiresAt time.Time)
	PairingRefused(reason runnerv1.PairRejection)
}

func EngineState(s engine.State) runnerv1.EngineState {
	switch s {
	case engine.StateUnpaired:
		return runnerv1.EngineState_ENGINE_STATE_UNPAIRED
	case engine.StateConnecting:
		return runnerv1.EngineState_ENGINE_STATE_CONNECTING
	case engine.StateConnected:
		return runnerv1.EngineState_ENGINE_STATE_CONNECTED
	case engine.StateDisconnected:
		return runnerv1.EngineState_ENGINE_STATE_DISCONNECTED
	}
	return runnerv1.EngineState_ENGINE_STATE_UNSPECIFIED
}

func DisconnectReason(r engine.Reason) runnerv1.DisconnectReason {
	switch r {
	case engine.ReasonLoggedOut:
		return runnerv1.DisconnectReason_DISCONNECT_REASON_LOGGED_OUT
	case engine.ReasonReplaced:
		return runnerv1.DisconnectReason_DISCONNECT_REASON_REPLACED
	case engine.ReasonConnectFailure:
		return runnerv1.DisconnectReason_DISCONNECT_REASON_CONNECT_FAILURE
	case engine.ReasonOwnerMismatch:
		return runnerv1.DisconnectReason_DISCONNECT_REASON_OWNER_MISMATCH
	case engine.ReasonPhoneUnreachable:
		return runnerv1.DisconnectReason_DISCONNECT_REASON_PHONE_UNREACHABLE
	case engine.ReasonOutdated:
		return runnerv1.DisconnectReason_DISCONNECT_REASON_OUTDATED
	case engine.ReasonRestartBudget:
		return runnerv1.DisconnectReason_DISCONNECT_REASON_RESTART_BUDGET
	case "temporary_ban":
		return runnerv1.DisconnectReason_DISCONNECT_REASON_TEMPORARY_BAN
	case "cat_refresh":
		return runnerv1.DisconnectReason_DISCONNECT_REASON_CAT_REFRESH
	}
	return runnerv1.DisconnectReason_DISCONNECT_REASON_UNSPECIFIED
}

func PairRejection(r engine.RejectReason) runnerv1.PairRejection {
	switch r {
	case engine.RejectOwnerMismatch:
		return runnerv1.PairRejection_PAIR_REJECTION_OWNER_MISMATCH
	case engine.RejectTimeout:
		return runnerv1.PairRejection_PAIR_REJECTION_TIMEOUT
	case engine.RejectCancelled:
		return runnerv1.PairRejection_PAIR_REJECTION_CANCELLED
	case engine.RejectAlreadyPaired:
		return runnerv1.PairRejection_PAIR_REJECTION_ALREADY_PAIRED
	case engine.RejectUnsupportedMethod:
		return runnerv1.PairRejection_PAIR_REJECTION_UNSUPPORTED_METHOD
	}
	return runnerv1.PairRejection_PAIR_REJECTION_ENGINE_ERROR
}

func statusProto(st StatusView, pending int) *runnerv1.EngineStatus {
	out := &runnerv1.EngineStatus{
		State:          EngineState(st.State),
		Paired:         st.Paired,
		Identity:       st.Identity,
		AcceptingSends: st.State == engine.StateConnected && st.Paired,
		PendingEvents:  clampUint32(pending),
	}
	if st.State == engine.StateDisconnected {
		out.Reason = DisconnectReason(st.Reason)
	}
	if !st.Since.IsZero() {
		out.Since = timestamppb.New(st.Since)
	}
	return out
}

func clampUint32(n int) uint32 {
	switch {
	case n <= 0:
		return 0
	case uint64(n) > math.MaxUint32:
		return math.MaxUint32
	}
	return uint32(n)
}
