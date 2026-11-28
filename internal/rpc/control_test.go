package rpc_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/rpc"
)

func TestNewValidatesOptions(t *testing.T) {
	base := func() rpc.Options {
		return rpc.Options{Engine: &fakeEngine{}, Pairing: rpc.NewPairing(), Token: testToken, ExpectedNumber: testNumber}
	}
	cases := map[string]func(*rpc.Options){
		"no engine":  func(o *rpc.Options) { o.Engine = nil },
		"no pairing": func(o *rpc.Options) { o.Pairing = nil },
		"no token":   func(o *rpc.Options) { o.Token = "" },
		"bad number": func(o *rpc.Options) { o.ExpectedNumber = "12ab" },
		"no number":  func(o *rpc.Options) { o.ExpectedNumber = "" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			o := base()
			mutate(&o)
			if _, err := rpc.New(o); err == nil {
				t.Fatal("New accepted invalid options")
			}
		})
	}
	o := base()
	o.ExpectedNumber = "+" + testNumber
	if _, err := rpc.New(o); err != nil {
		t.Fatalf("New with a leading plus: %v", err)
	}
}

func TestAuthUnaryAndStream(t *testing.T) {
	h := newHarness(t, nil)
	cases := []struct {
		name   string
		values []string
		ok     bool
	}{
		{"missing", nil, false},
		{"empty", []string{""}, false},
		{"no scheme", []string{testToken}, false},
		{"basic scheme", []string{"Basic " + testToken}, false},
		{"bearer without token", []string{"Bearer "}, false},
		{"wrong token", []string{"Bearer wrong-token"}, false},
		{"token prefix", []string{"Bearer " + testToken[:5]}, false},
		{"token with suffix", []string{"Bearer " + testToken + "x"}, false},
		{"two values", []string{"Bearer " + testToken, "Bearer " + testToken}, false},
		{"right", []string{"Bearer " + testToken}, true},
		{"right lower-case scheme", []string{"bearer " + testToken}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			for _, v := range tc.values {
				ctx = metadata.AppendToOutgoingContext(ctx, "authorization", v)
			}
			_, uerr := h.client.GetState(ctx, &runnerv1.GetStateRequest{})
			stream, err := h.client.Pair(ctx, &runnerv1.PairRequest{Method: runnerv1.PairMethod_PAIR_METHOD_CODE, ExpectedNumber: testNumber})
			if err != nil {
				t.Fatalf("Pair: %v", err)
			}
			_, serr := stream.Recv()
			for kind, err := range map[string]error{"unary": uerr, "stream": serr} {
				if tc.ok {
					if err != nil {
						t.Errorf("%s: %v", kind, err)
					}
					continue
				}
				st, _ := status.FromError(err)
				if st.Code() != codes.Unauthenticated || st.Message() != "missing or invalid credentials" {
					t.Errorf("%s: got %v, want the fixed UNAUTHENTICATED", kind, err)
				}
				if strings.Contains(st.Message(), testToken) {
					t.Errorf("%s: the error carries the token", kind)
				}
			}
		})
	}
	if strings.Contains(h.logs.String(), testToken) || strings.Contains(panicLog.String(), testToken) {
		t.Fatal("the token was logged")
	}
}

func TestHealthNeedsNoToken(t *testing.T) {
	h := newHarness(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	hc := healthpb.NewHealthClient(h.conn)
	for _, svc := range []string{"", runnerv1.RunnerService_ServiceDesc.ServiceName} {
		resp, err := hc.Check(ctx, &healthpb.HealthCheckRequest{Service: svc})
		if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
			t.Fatalf("Check(%q) = %v, %v", svc, resp, err)
		}
	}
}

func TestGetStateMapsTheStatus(t *testing.T) {
	since := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		in   rpc.StatusView
		want *runnerv1.EngineStatus
	}{
		{"unpaired", rpc.StatusView{State: engine.StateUnpaired}, &runnerv1.EngineStatus{State: runnerv1.EngineState_ENGINE_STATE_UNPAIRED}},
		{"connecting", rpc.StatusView{State: engine.StateConnecting, Paired: true, Identity: "id-1"}, &runnerv1.EngineStatus{State: runnerv1.EngineState_ENGINE_STATE_CONNECTING, Paired: true, Identity: "id-1"}},
		{"connected", rpc.StatusView{State: engine.StateConnected, Paired: true, Identity: "id-1", Since: since}, &runnerv1.EngineStatus{State: runnerv1.EngineState_ENGINE_STATE_CONNECTED, Paired: true, Identity: "id-1", AcceptingSends: true}},
		{"connected unpaired", rpc.StatusView{State: engine.StateConnected}, &runnerv1.EngineStatus{State: runnerv1.EngineState_ENGINE_STATE_CONNECTED}},
		{"shutdown", rpc.StatusView{State: engine.StateDisconnected, Reason: engine.Reason("shutdown"), Paired: true}, &runnerv1.EngineStatus{State: runnerv1.EngineState_ENGINE_STATE_DISCONNECTED, Paired: true}},
		{"unknown state", rpc.StatusView{State: "weird"}, &runnerv1.EngineStatus{}},
	}
	reasons := map[engine.Reason]runnerv1.DisconnectReason{
		engine.ReasonLoggedOut:        runnerv1.DisconnectReason_DISCONNECT_REASON_LOGGED_OUT,
		engine.ReasonReplaced:         runnerv1.DisconnectReason_DISCONNECT_REASON_REPLACED,
		engine.ReasonConnectFailure:   runnerv1.DisconnectReason_DISCONNECT_REASON_CONNECT_FAILURE,
		engine.ReasonOwnerMismatch:    runnerv1.DisconnectReason_DISCONNECT_REASON_OWNER_MISMATCH,
		engine.ReasonPhoneUnreachable: runnerv1.DisconnectReason_DISCONNECT_REASON_PHONE_UNREACHABLE,
		engine.ReasonOutdated:         runnerv1.DisconnectReason_DISCONNECT_REASON_OUTDATED,
		engine.ReasonRestartBudget:    runnerv1.DisconnectReason_DISCONNECT_REASON_RESTART_BUDGET,
		"temporary_ban":               runnerv1.DisconnectReason_DISCONNECT_REASON_TEMPORARY_BAN,
		"cat_refresh":                 runnerv1.DisconnectReason_DISCONNECT_REASON_CAT_REFRESH,
		"unheard_of":                  runnerv1.DisconnectReason_DISCONNECT_REASON_UNSPECIFIED,
	}
	for r, want := range reasons {
		cases = append(cases, struct {
			name string
			in   rpc.StatusView
			want *runnerv1.EngineStatus
		}{"reason " + string(r), rpc.StatusView{State: engine.StateDisconnected, Reason: r}, &runnerv1.EngineStatus{State: runnerv1.EngineState_ENGINE_STATE_DISCONNECTED, Reason: want}})
	}
	h := newHarness(t, nil)
	h.eng.pending = 7
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h.eng.setStatus(tc.in)
			resp, err := h.client.GetState(testCtx(t), &runnerv1.GetStateRequest{})
			if err != nil {
				t.Fatal(err)
			}
			got := resp.GetStatus()
			if got.GetPendingEvents() != 7 {
				t.Errorf("pending_events = %d", got.GetPendingEvents())
			}
			if tc.in.Since.IsZero() != (got.GetSince() == nil) || (got.GetSince() != nil && !got.GetSince().AsTime().Equal(tc.in.Since)) {
				t.Errorf("since = %v, want %v", got.GetSince(), tc.in.Since)
			}
			got.PendingEvents, got.Since = 0, nil
			if !proto.Equal(got, tc.want) {
				t.Errorf("status = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestPendingClamps(t *testing.T) {
	h := newHarness(t, nil)
	for in, want := range map[int]uint32{-3: 0, 0: 0, 1 << 40: 1<<32 - 1} {
		h.eng.mu.Lock()
		h.eng.pending = in
		h.eng.mu.Unlock()
		resp, err := h.client.GetState(testCtx(t), &runnerv1.GetStateRequest{})
		if err != nil || resp.GetStatus().GetPendingEvents() != want {
			t.Fatalf("pending %d: %v, %v", in, resp, err)
		}
	}
}

func TestControlCallsMapErrors(t *testing.T) {
	cases := []struct {
		err  error
		code codes.Code
	}{
		{nil, codes.OK},
		{engine.ErrAlreadyConnected, codes.OK},
		{fmt.Errorf("wrapped: %w", engine.ErrAlreadyConnected), codes.OK},
		{engine.ErrNotPaired, codes.FailedPrecondition},
		{engine.ErrOwnerMismatch, codes.FailedPrecondition},
		{engine.ErrLoggedOut, codes.FailedPrecondition},
		{engine.ErrPairingInProgress, codes.FailedPrecondition},
		{engine.ErrStopped, codes.Unavailable},
		{engine.ErrNotStarted, codes.Unavailable},
		{context.DeadlineExceeded, codes.DeadlineExceeded},
		{context.Canceled, codes.Canceled},
		{errors.New("secret-bearing engine detail"), codes.Internal},
	}
	h := newHarness(t, nil)
	h.eng.setStatus(rpc.StatusView{State: engine.StateDisconnected, Reason: engine.ReasonReplaced, Paired: true, Identity: "me"})
	want := &runnerv1.EngineStatus{State: runnerv1.EngineState_ENGINE_STATE_DISCONNECTED, Reason: runnerv1.DisconnectReason_DISCONNECT_REASON_REPLACED, Paired: true, Identity: "me"}
	calls := map[string]func(context.Context) (*runnerv1.EngineStatus, error){
		"Connect": func(ctx context.Context) (*runnerv1.EngineStatus, error) {
			r, err := h.client.Connect(ctx, &runnerv1.ConnectRequest{})
			return r.GetStatus(), err
		},
		"Reconnect": func(ctx context.Context) (*runnerv1.EngineStatus, error) {
			r, err := h.client.Reconnect(ctx, &runnerv1.ReconnectRequest{})
			return r.GetStatus(), err
		},
		"Logout": func(ctx context.Context) (*runnerv1.EngineStatus, error) {
			r, err := h.client.Logout(ctx, &runnerv1.LogoutRequest{})
			return r.GetStatus(), err
		},
	}
	for name, invoke := range calls {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%s/%v", name, tc.err), func(t *testing.T) {
				h.eng.mu.Lock()
				h.eng.connect = func() error { return tc.err }
				h.eng.reconnect = func() error { return tc.err }
				h.eng.logout = func(context.Context) error { return tc.err }
				h.eng.mu.Unlock()
				got, err := invoke(testCtx(t))
				st, _ := status.FromError(err)
				if st.Code() != tc.code {
					t.Fatalf("code = %v, want %v", st.Code(), tc.code)
				}
				if tc.code != codes.OK {
					if len(st.Details()) != 1 {
						t.Fatalf("details = %v", st.Details())
					}
					got, _ = st.Details()[0].(*runnerv1.EngineStatus)
					if strings.Contains(st.Message(), "secret") {
						t.Fatal("the engine's error text leaked")
					}
				}
				if !proto.Equal(got, want) {
					t.Fatalf("status = %v, want %v", got, want)
				}
			})
		}
	}
}

func TestLogoutPassesTheContext(t *testing.T) {
	h := newHarness(t, nil)
	h.eng.logout = func(ctx context.Context) error {
		if _, ok := ctx.Deadline(); !ok {
			return errors.New("no deadline")
		}
		return nil
	}
	if _, err := h.client.Logout(testCtx(t), &runnerv1.LogoutRequest{}); err != nil {
		t.Fatal(err)
	}
}

func TestVersionAndHistory(t *testing.T) {
	h := newHarness(t, nil)
	v, err := h.client.Version(testCtx(t), &runnerv1.VersionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	want := &runnerv1.VersionResponse{Version: "v1.2.3", Commit: "abc123", Channel: runnerv1.Channel_CHANNEL_GM, Engine: "fake", ProtocolVersion: "v0.2611.0", SourceUrl: "https://github.com/comms-broker/gm-runner", License: "AGPL-3.0-or-later"}
	if !proto.Equal(v, want) {
		t.Fatalf("Version = %v", v)
	}
	r, err := h.client.RequestHistory(testCtx(t), &runnerv1.RequestHistoryRequest{Chat: "gm:1", Count: 5})
	if err != nil || r.GetStatus() != runnerv1.HistoryRequestStatus_HISTORY_REQUEST_STATUS_UNSUPPORTED || r.GetRequestId() != "" {
		t.Fatalf("RequestHistory = %v, %v", r, err)
	}
}

func TestPanicsBecomeInternal(t *testing.T) {
	h := newHarness(t, nil)
	h.eng.statusHook = func() { panic("engine detail that must stay inside") }
	_, err := h.client.GetState(testCtx(t), &runnerv1.GetStateRequest{})
	if st, _ := status.FromError(err); st.Code() != codes.Internal || st.Message() != "internal error" {
		t.Fatalf("unary panic: %v", err)
	}
	stream, err := h.client.Pair(testCtx(t), &runnerv1.PairRequest{Method: runnerv1.PairMethod_PAIR_METHOD_QR, ExpectedNumber: testNumber})
	if err != nil {
		t.Fatal(err)
	}
	_, err = stream.Recv()
	if st, _ := status.FromError(err); st.Code() != codes.Internal || st.Message() != "internal error" {
		t.Fatalf("stream panic: %v", err)
	}
	h.eng.mu.Lock()
	h.eng.statusHook = nil
	h.eng.mu.Unlock()
	if _, err := h.client.GetState(testCtx(t), &runnerv1.GetStateRequest{}); err != nil {
		t.Fatalf("the server did not survive the panic: %v", err)
	}
	if strings.Contains(panicLog.String(), "engine detail") {
		t.Fatal("the panic value was logged")
	}
}

func TestShutdownForcesAfterTheDeadline(t *testing.T) {
	for name, mutate := range map[string]func(*rpc.Options){
		"context deadline": nil,
		"drain grace":      func(o *rpc.Options) { o.DrainGrace = 100 * time.Millisecond },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, mutate)
			entered := make(chan struct{})
			h.eng.logout = func(ctx context.Context) error {
				close(entered)
				<-ctx.Done()
				return ctx.Err()
			}
			done := make(chan error, 1)
			go func() {
				_, err := h.client.Logout(testCtx(t), &runnerv1.LogoutRequest{})
				done <- err
			}()
			<-entered
			timeout := time.Minute
			if mutate == nil {
				timeout = 100 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			start := time.Now()
			h.server.Shutdown(ctx)
			if time.Since(start) > 3*time.Second {
				t.Fatal("Shutdown did not honour its deadline")
			}
			if err := <-done; err == nil {
				t.Fatal("the call survived the shutdown")
			}
		})
	}
}

func TestShutdownEndsLongLivedStreams(t *testing.T) {
	h := newHarness(t, nil)
	h.eng.pairQR = func(context.Context) (string, error) { return qrFirst, nil }
	body := newBody(nil)
	body.r = blocking{done: body.done}
	h.eng.fetch = func(context.Context, engine.Media, engine.MediaLimits) (io.ReadCloser, error) { return body, nil }
	pair, err := h.client.Pair(testCtx(t), qrRequest())
	if err != nil {
		t.Fatal(err)
	}
	if r, err := pair.Recv(); err != nil || r.GetQr() == nil {
		t.Fatalf("pair = %v, %v", r, err)
	}
	media, err := h.client.FetchMedia(testCtx(t), mediaRequest(t, 10))
	if err != nil {
		t.Fatal(err)
	}
	if part, err := media.Recv(); err != nil || part.GetHeader() == nil {
		t.Fatalf("media = %v, %v", part, err)
	}
	watch, err := healthpb.NewHealthClient(h.conn).Watch(testCtx(t), &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := watch.Recv(); err != nil || r.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("watch = %v, %v", r, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	start := time.Now()
	h.server.Shutdown(ctx)
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("Shutdown waited %v for long-lived streams", d)
	}
	got, err := recvAll(t, pair)
	if err != nil || len(got) != 1 || got[0].GetRejected().GetReason() != runnerv1.PairRejection_PAIR_REJECTION_CANCELLED {
		t.Fatalf("pair ended with %v, %v", got, err)
	}
	if h.eng.cancelCount() != 1 {
		t.Fatal("the pairing was not cancelled")
	}
	if r := fetchAll(media); status.Code(r.err) != codes.Unavailable || r.trailer != nil {
		t.Fatalf("media ended with %+v", r)
	}
	eventually(t, "the media body to be closed", body.closed.Load)
	for {
		r, err := watch.Recv()
		if err != nil {
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("watch ended with %v", err)
			}
			break
		}
		if r.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
			t.Fatalf("watch = %v", r)
		}
	}
}
