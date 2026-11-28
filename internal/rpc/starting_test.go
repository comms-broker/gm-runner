package rpc_test

import (
	"context"
	"io"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/rpc"
)

func TestAStartingRunnerIsNotReportedAsStopped(t *testing.T) {
	h := newHarness(t, nil)
	for _, tc := range []struct {
		err  error
		want string
	}{
		{engine.ErrNotStarted, rpc.MessageStarting},
		{engine.ErrStopped, rpc.MessageNotRunning},
	} {
		h.eng.mu.Lock()
		h.eng.connect = func() error { return tc.err }
		h.eng.reconnect = func() error { return tc.err }
		h.eng.logout = func(context.Context) error { return tc.err }
		h.eng.pairGoogle = func(context.Context, map[string]string) (string, error) { return "", tc.err }
		h.eng.fetch = func(context.Context, engine.Media, engine.MediaLimits) (io.ReadCloser, error) { return nil, tc.err }
		h.eng.mu.Unlock()
		calls := map[string]func(context.Context) error{
			"Connect": func(ctx context.Context) error {
				_, err := h.client.Connect(ctx, &runnerv1.ConnectRequest{})
				return err
			},
			"Reconnect": func(ctx context.Context) error {
				_, err := h.client.Reconnect(ctx, &runnerv1.ReconnectRequest{})
				return err
			},
			"Logout": func(ctx context.Context) error {
				_, err := h.client.Logout(ctx, &runnerv1.LogoutRequest{})
				return err
			},
			"Pair": func(ctx context.Context) error {
				stream, err := h.client.Pair(ctx, googleRequest())
				if err != nil {
					return err
				}
				_, err = recvAll(t, stream)
				return err
			},
			"FetchMedia": func(ctx context.Context) error {
				stream, err := h.client.FetchMedia(ctx, mediaRequest(t, 10))
				if err != nil {
					return err
				}
				return fetchAll(stream).err
			},
		}
		for name, call := range calls {
			st, _ := status.FromError(call(testCtx(t)))
			if st.Code() != codes.Unavailable || st.Message() != tc.want {
				t.Errorf("%s with %v = %v %q, want UNAVAILABLE %q", name, tc.err, st.Code(), st.Message(), tc.want)
			}
		}
	}
}
