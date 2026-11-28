package rpc_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/rpc"
)

const (
	qrFirst   = "QRSECRET-first-payload"
	qrSecond  = "QRSECRET-second-payload"
	emojiSecr = "🦊EMOJISECRET"
	cookieVal = "COOKIESECRET-value"
)

type recordingObserver struct {
	mu      sync.Mutex
	issued  []time.Time
	refused []runnerv1.PairRejection
}

func (o *recordingObserver) PairingIssued(exp time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.issued = append(o.issued, exp)
}

func (o *recordingObserver) PairingRefused(r runnerv1.PairRejection) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.refused = append(o.refused, r)
}

func (o *recordingObserver) snapshot() ([]time.Time, []runnerv1.PairRejection) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]time.Time(nil), o.issued...), append([]runnerv1.PairRejection(nil), o.refused...)
}

func qrRequest() *runnerv1.PairRequest {
	return &runnerv1.PairRequest{Method: runnerv1.PairMethod_PAIR_METHOD_QR, ExpectedNumber: testNumber}
}

func googleRequest() *runnerv1.PairRequest {
	return &runnerv1.PairRequest{Method: runnerv1.PairMethod_PAIR_METHOD_GOOGLE_ACCOUNT, ExpectedNumber: testNumber, GoogleCookies: map[string]string{"SID": cookieVal}}
}

func recvAll(t *testing.T, stream grpc.ServerStreamingClient[runnerv1.PairResponse]) ([]*runnerv1.PairResponse, error) {
	t.Helper()
	var out []*runnerv1.PairResponse
	for {
		r, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		out = append(out, r)
	}
}

func assertNoSecrets(t *testing.T, h *harness, errs ...error) {
	t.Helper()
	secrets := []string{"QRSECRET", "EMOJISECRET", "🦊", "COOKIESECRET"}
	texts := []string{h.logs.String(), panicLog.String()}
	for _, err := range errs {
		if err != nil {
			texts = append(texts, err.Error())
		}
	}
	for _, text := range texts {
		for _, s := range secrets {
			if strings.Contains(text, s) {
				t.Fatalf("a pairing secret leaked: %q", text)
			}
		}
	}
}

func TestPairQRStreamsPayloadsThenSucceeds(t *testing.T) {
	obs := &recordingObserver{}
	h := newHarness(t, func(o *rpc.Options) { o.Observer = obs })
	h.eng.pairQR = func(context.Context) (string, error) { return qrFirst, nil }
	stream, err := h.client.Pair(testCtx(t), qrRequest())
	if err != nil {
		t.Fatal(err)
	}
	r, err := stream.Recv()
	if err != nil || r.GetQr().GetPayload() != qrFirst {
		t.Fatalf("first = %v, %v", r, err)
	}
	if !r.GetQr().GetExpiresAt().AsTime().Equal(time.Unix(1700000000, 0).Add(rpc.DefaultQRLifetime)) {
		t.Fatalf("fallback expiry = %v", r.GetQr().GetExpiresAt().AsTime())
	}
	exp := time.Unix(1700000100, 0)
	h.pairing.PairingQR(qrFirst, exp)
	h.pairing.PairingEmoji(emojiSecr, exp)
	h.pairing.PairingQR(qrSecond, exp)
	r, err = stream.Recv()
	if err != nil || r.GetQr().GetPayload() != qrSecond || !r.GetQr().GetExpiresAt().AsTime().Equal(exp) {
		t.Fatalf("second = %v, %v", r, err)
	}
	h.pairing.PairingSucceeded("15550100001")
	h.pairing.PairingRejected(engine.RejectTimeout)
	rest, err := recvAll(t, stream)
	if err != nil || len(rest) != 1 || rest[0].GetSucceeded().GetIdentity() != "15550100001" {
		t.Fatalf("rest = %v, %v", rest, err)
	}
	issued, refused := obs.snapshot()
	if len(issued) != 2 || !issued[1].Equal(exp) || len(refused) != 0 {
		t.Fatalf("observer issued=%v refused=%v", issued, refused)
	}
	if h.eng.cancelCount() != 0 {
		t.Fatal("a completed pairing was cancelled")
	}
	assertNoSecrets(t, h)
}

func TestPairUsesTheNotifiedExpiryOfTheFirstPayload(t *testing.T) {
	h := newHarness(t, nil)
	exp := time.Unix(1700000555, 0)
	h.eng.pairQR = func(context.Context) (string, error) {
		h.pairing.PairingQR(qrSecond, exp)
		h.pairing.PairingRejected(engine.RejectAborted)
		h.pairing.PairingQR(qrFirst, exp)
		return qrFirst, nil
	}
	stream, err := h.client.Pair(testCtx(t), qrRequest())
	if err != nil {
		t.Fatal(err)
	}
	r, err := stream.Recv()
	if err != nil || r.GetQr().GetPayload() != qrFirst || !r.GetQr().GetExpiresAt().AsTime().Equal(exp) {
		t.Fatalf("first = %v, %v", r, err)
	}
	h.pairing.PairingRejected(engine.RejectOwnerMismatch)
	rest, err := recvAll(t, stream)
	if err != nil || len(rest) != 1 || rest[0].GetRejected().GetReason() != runnerv1.PairRejection_PAIR_REJECTION_OWNER_MISMATCH {
		t.Fatalf("an earlier attempt's payload or outcome was not discarded: %v, %v", rest, err)
	}
}

func TestPairKeepsNotificationsThatPrecedeTheReturnedPayload(t *testing.T) {
	exp1, exp2 := time.Unix(1700000111, 0), time.Unix(1700000222, 0)
	cases := []struct {
		name   string
		notify func(p *rpc.Pairing)
		later  func(p *rpc.Pairing)
		want   []string
	}{
		{
			name:   "success before the payload returned",
			notify: func(p *rpc.Pairing) { p.PairingSucceeded("15550100001") },
			want:   []string{"qr:" + qrFirst, "succeeded:15550100001"},
		},
		{
			name:   "success after an earlier attempt's rejection",
			notify: func(p *rpc.Pairing) { p.PairingRejected(engine.RejectAborted); p.PairingSucceeded("15550100001") },
			want:   []string{"qr:" + qrFirst, "succeeded:15550100001"},
		},
		{
			name:   "refresh before the payload returned",
			notify: func(p *rpc.Pairing) { p.PairingQR(qrFirst, exp1); p.PairingQR(qrSecond, exp2) },
			later:  func(p *rpc.Pairing) { p.PairingRejected(engine.RejectTimeout) },
			want:   []string{"qr:" + qrFirst, "qr:" + qrSecond, "rejected:PAIR_REJECTION_TIMEOUT"},
		},
		{
			name:   "refresh after an earlier attempt's rejection",
			notify: func(p *rpc.Pairing) { p.PairingRejected(engine.RejectAborted); p.PairingQR(qrSecond, exp2) },
			later:  func(p *rpc.Pairing) { p.PairingSucceeded("15550100001") },
			want:   []string{"qr:" + qrFirst, "qr:" + qrSecond, "succeeded:15550100001"},
		},
		{
			name:   "rejection after the payload was notified",
			notify: func(p *rpc.Pairing) { p.PairingQR(qrFirst, exp1); p.PairingRejected(engine.RejectFailed) },
			want:   []string{"qr:" + qrFirst, "rejected:PAIR_REJECTION_ENGINE_ERROR"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, func(o *rpc.Options) { o.PairTimeout = 2 * time.Second })
			h.eng.pairQR = func(context.Context) (string, error) {
				tc.notify(h.pairing)
				return qrFirst, nil
			}
			stream, err := h.client.Pair(testCtx(t), qrRequest())
			if err != nil {
				t.Fatal(err)
			}
			qrs := 0
			for _, w := range tc.want {
				if strings.HasPrefix(w, "qr:") {
					qrs++
				}
			}
			var got []string
			for {
				r, err := stream.Recv()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				switch {
				case r.GetQr() != nil:
					got = append(got, "qr:"+r.GetQr().GetPayload())
					if len(got) == qrs && tc.later != nil {
						tc.later(h.pairing)
					}
				case r.GetSucceeded() != nil:
					got = append(got, "succeeded:"+r.GetSucceeded().GetIdentity())
				default:
					got = append(got, "rejected:"+r.GetRejected().GetReason().String())
				}
			}
			if strings.Join(got, ",") != strings.Join(tc.want, ",") {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestPairTimeoutReportsAPairingTheEngineCompleted(t *testing.T) {
	h := newHarness(t, func(o *rpc.Options) { o.PairTimeout = 50 * time.Millisecond })
	h.eng.pairQR = func(context.Context) (string, error) {
		h.eng.setStatus(rpc.StatusView{State: engine.StateConnecting, Paired: true, Identity: "15550100001"})
		return qrFirst, nil
	}
	stream, err := h.client.Pair(testCtx(t), qrRequest())
	if err != nil {
		t.Fatal(err)
	}
	got, err := recvAll(t, stream)
	if err != nil || len(got) != 2 || got[1].GetSucceeded().GetIdentity() != "15550100001" {
		t.Fatalf("got %v, %v", got, err)
	}
	if h.eng.cancelCount() != 0 {
		t.Fatal("a completed pairing was cancelled")
	}
}

func TestPairGoogleStreamsTheEmoji(t *testing.T) {
	obs := &recordingObserver{}
	h := newHarness(t, func(o *rpc.Options) { o.Observer = obs })
	var gotCookies map[string]string
	h.eng.pairGoogle = func(_ context.Context, c map[string]string) (string, error) {
		gotCookies = c
		return emojiSecr, nil
	}
	stream, err := h.client.Pair(testCtx(t), googleRequest())
	if err != nil {
		t.Fatal(err)
	}
	r, err := stream.Recv()
	if err != nil || r.GetConfirmation().GetEmoji() != emojiSecr {
		t.Fatalf("first = %v, %v", r, err)
	}
	if !r.GetConfirmation().GetExpiresAt().AsTime().Equal(time.Unix(1700000000, 0).Add(rpc.DefaultEmojiLifetime)) {
		t.Fatalf("expiry = %v", r.GetConfirmation().GetExpiresAt())
	}
	if gotCookies["SID"] != cookieVal {
		t.Fatalf("cookies = %v", gotCookies)
	}
	h.pairing.PairingQR(qrFirst, time.Time{})
	h.pairing.PairingEmoji(emojiSecr, time.Unix(1700000999, 0))
	h.pairing.PairingRejected(engine.RejectDeclined)
	rest, err := recvAll(t, stream)
	if err != nil || len(rest) != 1 || rest[0].GetRejected().GetReason() != runnerv1.PairRejection_PAIR_REJECTION_CANCELLED {
		t.Fatalf("rest = %v, %v", rest, err)
	}
	if issued, _ := obs.snapshot(); len(issued) != 1 {
		t.Fatalf("issued = %v", issued)
	}
	assertNoSecrets(t, h)
}

func TestPairRequestChecks(t *testing.T) {
	obs := &recordingObserver{}
	h := newHarness(t, func(o *rpc.Options) { o.Observer = obs })
	cases := []struct {
		name   string
		req    *runnerv1.PairRequest
		code   codes.Code
		reason runnerv1.PairRejection
	}{
		{"code method", &runnerv1.PairRequest{Method: runnerv1.PairMethod_PAIR_METHOD_CODE, ExpectedNumber: testNumber}, codes.OK, runnerv1.PairRejection_PAIR_REJECTION_UNSUPPORTED_METHOD},
		{"unspecified method", &runnerv1.PairRequest{ExpectedNumber: testNumber}, codes.OK, runnerv1.PairRejection_PAIR_REJECTION_UNSUPPORTED_METHOD},
		{"unknown method", &runnerv1.PairRequest{Method: 99, ExpectedNumber: testNumber}, codes.OK, runnerv1.PairRejection_PAIR_REJECTION_UNSUPPORTED_METHOD},
		{"other number", &runnerv1.PairRequest{Method: runnerv1.PairMethod_PAIR_METHOD_QR, ExpectedNumber: "15550100002"}, codes.FailedPrecondition, 0},
		{"number with plus", &runnerv1.PairRequest{Method: runnerv1.PairMethod_PAIR_METHOD_QR, ExpectedNumber: "+" + testNumber}, codes.FailedPrecondition, 0},
		{"no number", &runnerv1.PairRequest{Method: runnerv1.PairMethod_PAIR_METHOD_QR}, codes.FailedPrecondition, 0},
		{"google without cookies", &runnerv1.PairRequest{Method: runnerv1.PairMethod_PAIR_METHOD_GOOGLE_ACCOUNT, ExpectedNumber: testNumber}, codes.InvalidArgument, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stream, err := h.client.Pair(testCtx(t), tc.req)
			if err != nil {
				t.Fatal(err)
			}
			got, err := recvAll(t, stream)
			if code := status.Code(err); code != tc.code {
				t.Fatalf("code = %v (%v)", code, err)
			}
			if tc.code == codes.OK && (len(got) != 1 || got[0].GetRejected().GetReason() != tc.reason) {
				t.Fatalf("responses = %v", got)
			}
			if tc.code != codes.OK && strings.Contains(status.Convert(err).Message(), testNumber) {
				t.Fatal("the number appears in the error")
			}
		})
	}
	if _, refused := obs.snapshot(); len(refused) != 3 {
		t.Fatalf("refused = %v", refused)
	}
	if h.eng.cancelCount() != 0 {
		t.Fatal("a refused request cancelled a pairing")
	}
}

func TestPairAlreadyPaired(t *testing.T) {
	obs := &recordingObserver{}
	h := newHarness(t, func(o *rpc.Options) { o.Observer = obs })
	h.eng.setStatus(rpc.StatusView{State: engine.StateConnected, Paired: true})
	otherNumber := qrRequest()
	otherNumber.ExpectedNumber = "15550100002"
	noCookies := googleRequest()
	noCookies.GoogleCookies = nil
	for _, req := range []*runnerv1.PairRequest{qrRequest(), googleRequest(), otherNumber, noCookies} {
		stream, err := h.client.Pair(testCtx(t), req)
		if err != nil {
			t.Fatal(err)
		}
		got, err := recvAll(t, stream)
		if err != nil || len(got) != 1 || got[0].GetRejected().GetReason() != runnerv1.PairRejection_PAIR_REJECTION_ALREADY_PAIRED {
			t.Fatalf("got %v, %v", got, err)
		}
	}
	h.eng.setStatus(rpc.StatusView{State: engine.StateUnpaired})
	h.eng.pairQR = func(context.Context) (string, error) { return "", engine.ErrAlreadyPaired }
	stream, _ := h.client.Pair(testCtx(t), qrRequest())
	got, err := recvAll(t, stream)
	if err != nil || len(got) != 1 || got[0].GetRejected().GetReason() != runnerv1.PairRejection_PAIR_REJECTION_ALREADY_PAIRED {
		t.Fatalf("engine-reported: %v, %v", got, err)
	}
	if _, refused := obs.snapshot(); len(refused) != 5 {
		t.Fatalf("refused = %v", refused)
	}
}

func TestPairStartErrors(t *testing.T) {
	cases := []struct {
		err    error
		code   codes.Code
		reason runnerv1.PairRejection
	}{
		{engine.ErrPairFailed, codes.OK, runnerv1.PairRejection_PAIR_REJECTION_ENGINE_ERROR},
		{errors.New("odd"), codes.OK, runnerv1.PairRejection_PAIR_REJECTION_ENGINE_ERROR},
		{nil, codes.OK, runnerv1.PairRejection_PAIR_REJECTION_ENGINE_ERROR},
		{context.DeadlineExceeded, codes.OK, runnerv1.PairRejection_PAIR_REJECTION_ENGINE_ERROR},
		{engine.ErrInvalidCookies, codes.InvalidArgument, 0},
		{engine.ErrPairingInProgress, codes.OK, runnerv1.PairRejection_PAIR_REJECTION_IN_PROGRESS},
		{engine.ErrPairRateLimited, codes.ResourceExhausted, 0},
		{engine.ErrPairingNotAllowed, codes.FailedPrecondition, 0},
		{engine.ErrStopped, codes.Unavailable, 0},
		{engine.ErrNotStarted, codes.Unavailable, 0},
	}
	h := newHarness(t, nil)
	for _, tc := range cases {
		t.Run(status.Code(tc.err).String()+"/"+errString(tc.err), func(t *testing.T) {
			h.eng.mu.Lock()
			h.eng.pairGoogle = func(context.Context, map[string]string) (string, error) { return "", tc.err }
			h.eng.mu.Unlock()
			stream, err := h.client.Pair(testCtx(t), googleRequest())
			if err != nil {
				t.Fatal(err)
			}
			got, err := recvAll(t, stream)
			if code := status.Code(err); code != tc.code {
				t.Fatalf("code = %v", code)
			}
			if tc.code == codes.OK && (len(got) != 1 || got[0].GetRejected().GetReason() != tc.reason) {
				t.Fatalf("got %v", got)
			}
			assertNoSecrets(t, h, err)
		})
	}
}

func errString(err error) string {
	if err == nil {
		return "empty"
	}
	return err.Error()
}

func TestPairOneAtATime(t *testing.T) {
	h := newHarness(t, nil)
	h.eng.pairQR = func(context.Context) (string, error) { return qrFirst, nil }
	ctx, cancel := context.WithCancel(testCtx(t))
	first, err := h.client.Pair(ctx, qrRequest())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Recv(); err != nil {
		t.Fatal(err)
	}
	for _, req := range []*runnerv1.PairRequest{qrRequest(), googleRequest()} {
		second, err := h.client.Pair(testCtx(t), req)
		if err != nil {
			t.Fatal(err)
		}
		got, err := recvAll(t, second)
		if err != nil || len(got) != 1 || got[0].GetRejected().GetReason() != runnerv1.PairRejection_PAIR_REJECTION_IN_PROGRESS {
			t.Fatalf("second pairing = %v, %v", got, err)
		}
	}
	if h.eng.cancelCount() != 0 {
		t.Fatal("a refused pairing cancelled the running one")
	}
	h.pairing.PairingQR(qrSecond, time.Time{})
	if r, err := first.Recv(); err != nil || r.GetQr().GetPayload() != qrSecond {
		t.Fatalf("the first pairing lost its refreshed payload: %v, %v", r, err)
	}
	cancel()
	eventually(t, "the cancelled pairing to release the slot", func() bool { return h.eng.cancelCount() == 1 })
	h.eng.mu.Lock()
	h.eng.pairQR = func(context.Context) (string, error) { return qrSecond, nil }
	h.eng.mu.Unlock()
	third, err := h.client.Pair(testCtx(t), qrRequest())
	if err != nil {
		t.Fatal(err)
	}
	var r *runnerv1.PairResponse
	eventually(t, "a new pairing", func() bool {
		r, err = third.Recv()
		if r.GetRejected().GetReason() == runnerv1.PairRejection_PAIR_REJECTION_IN_PROGRESS {
			third, _ = h.client.Pair(testCtx(t), qrRequest())
			return false
		}
		return true
	})
	if err != nil || r.GetQr().GetPayload() != qrSecond {
		t.Fatalf("third = %v, %v", r, err)
	}
}

func TestPairCancelledStreamCancelsThePairing(t *testing.T) {
	t.Run("while waiting for the first payload", func(t *testing.T) {
		h := newHarness(t, nil)
		entered := make(chan struct{})
		returned := make(chan struct{})
		h.eng.pairQR = func(ctx context.Context) (string, error) {
			defer close(returned)
			close(entered)
			<-ctx.Done()
			return "", ctx.Err()
		}
		ctx, cancel := context.WithCancel(testCtx(t))
		stream, err := h.client.Pair(ctx, qrRequest())
		if err != nil {
			t.Fatal(err)
		}
		<-entered
		cancel()
		if _, err := stream.Recv(); status.Code(err) != codes.Canceled {
			t.Fatalf("Recv = %v", err)
		}
		eventually(t, "CancelPair", func() bool { return h.eng.cancelCount() == 1 })
		<-returned
	})
	t.Run("after a payload", func(t *testing.T) {
		h := newHarness(t, nil)
		h.eng.pairQR = func(context.Context) (string, error) { return qrFirst, nil }
		ctx, cancel := context.WithCancel(testCtx(t))
		stream, err := h.client.Pair(ctx, qrRequest())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Recv(); err != nil {
			t.Fatal(err)
		}
		cancel()
		eventually(t, "CancelPair", func() bool { return h.eng.cancelCount() == 1 })
		eventually(t, "the slot to be released", func() bool {
			s, err := h.client.Pair(testCtx(t), qrRequest())
			if err != nil {
				return false
			}
			r, err := s.Recv()
			return err == nil && r.GetRejected().GetReason() != runnerv1.PairRejection_PAIR_REJECTION_IN_PROGRESS
		})
		assertNoSecrets(t, h)
	})
}

func TestPairTimeout(t *testing.T) {
	h := newHarness(t, func(o *rpc.Options) { o.PairTimeout = 50 * time.Millisecond })
	h.eng.pairQR = func(context.Context) (string, error) { return qrFirst, nil }
	stream, err := h.client.Pair(testCtx(t), qrRequest())
	if err != nil {
		t.Fatal(err)
	}
	got, err := recvAll(t, stream)
	if err != nil || len(got) != 2 || got[1].GetRejected().GetReason() != runnerv1.PairRejection_PAIR_REJECTION_TIMEOUT {
		t.Fatalf("got %v, %v", got, err)
	}
	if h.eng.cancelCount() != 1 {
		t.Fatal("the timed-out pairing was not cancelled")
	}
}

func TestPairingToleratesOutcomesWithoutAStream(t *testing.T) {
	p := rpc.NewPairing()
	p.PairingQR(qrFirst, time.Now())
	p.PairingEmoji(emojiSecr, time.Now())
	p.PairingSucceeded("id")
	p.PairingRejected(engine.RejectTimeout)
	h := newHarness(t, nil)
	h.pairing.PairingSucceeded("stale")
	h.pairing.PairingRejected(engine.RejectAborted)
	h.eng.pairQR = func(context.Context) (string, error) { return qrFirst, nil }
	stream, err := h.client.Pair(testCtx(t), qrRequest())
	if err != nil {
		t.Fatal(err)
	}
	if r, err := stream.Recv(); err != nil || r.GetQr() == nil {
		t.Fatalf("first = %v, %v", r, err)
	}
	h.pairing.PairingRejected(engine.RejectOwnerUnknown)
	got, err := recvAll(t, stream)
	if err != nil || len(got) != 1 || got[0].GetRejected().GetReason() != runnerv1.PairRejection_PAIR_REJECTION_OWNER_MISMATCH {
		t.Fatalf("got %v, %v", got, err)
	}
}

func TestPairRejectionMapping(t *testing.T) {
	for in, want := range map[engine.RejectReason]runnerv1.PairRejection{
		engine.RejectOwnerMismatch: runnerv1.PairRejection_PAIR_REJECTION_OWNER_MISMATCH,
		engine.RejectOwnerUnknown:  runnerv1.PairRejection_PAIR_REJECTION_OWNER_MISMATCH,
		engine.RejectTimeout:       runnerv1.PairRejection_PAIR_REJECTION_TIMEOUT,
		engine.RejectDeclined:      runnerv1.PairRejection_PAIR_REJECTION_CANCELLED,
		engine.RejectAborted:       runnerv1.PairRejection_PAIR_REJECTION_CANCELLED,
		engine.RejectFailed:        runnerv1.PairRejection_PAIR_REJECTION_ENGINE_ERROR,
		engine.RejectSuperseded:    runnerv1.PairRejection_PAIR_REJECTION_ENGINE_ERROR,
		"":                         runnerv1.PairRejection_PAIR_REJECTION_ENGINE_ERROR,
	} {
		if got := rpc.PairRejection(in); got != want {
			t.Errorf("PairRejection(%q) = %v, want %v", in, got, want)
		}
	}
}
