package rpc_test

import (
	"context"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/rpc"
)

type countingHandler struct{ rpcs atomic.Int32 }

func (h *countingHandler) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	h.rpcs.Add(1)
	return ctx
}

func (*countingHandler) HandleRPC(context.Context, stats.RPCStats) {}

func (*countingHandler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (*countingHandler) HandleConn(context.Context, stats.ConnStats) {}

func TestServerOptionsAreApplied(t *testing.T) {
	counter := &countingHandler{}
	h := newHarness(t, func(o *rpc.Options) { o.ServerOptions = []grpc.ServerOption{grpc.StatsHandler(counter)} })
	if _, err := h.client.GetState(testCtx(t), &runnerv1.GetStateRequest{}); err != nil {
		t.Fatal(err)
	}
	if counter.rpcs.Load() != 1 {
		t.Fatalf("the stats handler saw %d calls", counter.rpcs.Load())
	}
}
