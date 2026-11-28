package rpc_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/rpc"
)

const (
	testSendID = "snd_0123456789abcdef"
	testWireID = "tmp_112632673232"
	testChat   = "gm:conv-42"
	testSender = "gm:+15550100001"
)

func TestWireIDMatchesTheContractVectors(t *testing.T) {
	raw, err := os.ReadFile("../../proto/testdata/seal_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v struct {
		WireIDs []struct {
			SendID string `json:"send_id"`
			GM     string `json:"gm"`
		} `json:"wire_ids"`
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	if len(v.WireIDs) == 0 {
		t.Fatal("no wire id vectors")
	}
	for _, vec := range v.WireIDs {
		if got := rpc.WireID(vec.SendID); got != vec.GM {
			t.Errorf("WireID(%s) = %s, want %s", vec.SendID, got, vec.GM)
		}
	}
}

func TestValidSendID(t *testing.T) {
	for s, want := range map[string]bool{
		"snd_0123456789abcdef":  true,
		"snd_0123456789ABCDEF":  false,
		"snd_0123456789abcde":   false,
		"snd_0123456789abcdef0": false,
		"snx_0123456789abcdef":  false,
		"snd_0123456789abcdeg":  false,
		"":                      false,
	} {
		if rpc.ValidSendID(s) != want {
			t.Errorf("ValidSendID(%q) != %v", s, want)
		}
	}
}

type fakeBudget struct {
	mu      sync.Mutex
	ok      bool
	retryAt time.Time
	reserve int
	refund  int
}

func (b *fakeBudget) Reserve(time.Time) (bool, time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.reserve++
	return b.ok, b.retryAt
}

func (b *fakeBudget) Refund(time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refund++
}

func (b *fakeBudget) counts() (int, int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.reserve, b.refund
}

func validSend() *runnerv1.SendRequest {
	return &runnerv1.SendRequest{SendId: testSendID, Chat: testChat, Text: "hello there"}
}

func TestSendValidation(t *testing.T) {
	budget := &fakeBudget{ok: true}
	h := newHarness(t, func(o *rpc.Options) { o.Budget = budget })
	cases := map[string]func(*runnerv1.SendRequest){
		"no send_id":        func(r *runnerv1.SendRequest) { r.SendId = "" },
		"bad send_id":       func(r *runnerv1.SendRequest) { r.SendId = "snd_xyz" },
		"upper send_id":     func(r *runnerv1.SendRequest) { r.SendId = "snd_0123456789ABCDEF" },
		"no chat":           func(r *runnerv1.SendRequest) { r.Chat = "" },
		"chat w/o prefix":   func(r *runnerv1.SendRequest) { r.Chat = "conv-42" },
		"wa chat":           func(r *runnerv1.SendRequest) { r.Chat = "wa:conv-42" },
		"chat with space":   func(r *runnerv1.SendRequest) { r.Chat = "gm:conv 42" },
		"empty text":        func(r *runnerv1.SendRequest) { r.Text = "" },
		"blank text":        func(r *runnerv1.SendRequest) { r.Text = " \n\t" },
		"long text":         func(r *runnerv1.SendRequest) { r.Text = strings.Repeat("a", 65537) },
		"empty quote":       func(r *runnerv1.SendRequest) { r.Quote = &runnerv1.SendQuote{} },
		"quote with space":  func(r *runnerv1.SendRequest) { r.Quote = &runnerv1.SendQuote{MessageId: "a b"} },
		"quote id too long": func(r *runnerv1.SendRequest) { r.Quote = &runnerv1.SendQuote{MessageId: strings.Repeat("m", 129)} },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			req := validSend()
			mutate(req)
			_, err := h.client.Send(testCtx(t), req)
			st, _ := status.FromError(err)
			if st.Code() != codes.InvalidArgument {
				t.Fatalf("code = %v", st.Code())
			}
			if req.GetText() != "" && strings.TrimSpace(req.GetText()) != "" && strings.Contains(st.Message(), req.GetText()) {
				t.Fatal("the text appears in the error")
			}
		})
	}
	bad := validSend()
	bad.Text = "ok \xff"
	if _, err := h.client.Send(testCtx(t), bad); err == nil {
		t.Fatal("invalid UTF-8 was accepted")
	}
	if len(h.eng.sends) != 0 {
		t.Fatalf("the engine was called %d times", len(h.eng.sends))
	}
	if r, _ := budget.counts(); r != 0 {
		t.Fatal("the budget was consulted for an invalid request")
	}
	for _, ok := range []string{strings.Repeat("a", 65536), strings.Repeat("é", 32768)} {
		req := validSend()
		req.Text = ok
		if _, err := h.client.Send(testCtx(t), req); err != nil {
			t.Fatalf("a %d-byte text was refused: %v", len(ok), err)
		}
	}
}

func TestSendPassesTheDerivedRequest(t *testing.T) {
	h := newHarness(t, nil)
	req := validSend()
	req.Quote = &runnerv1.SendQuote{MessageId: "msg-7", Participant: "gm:+15550100002", Text: "quoted"}
	resp, err := h.client.Send(testCtx(t), req)
	if err != nil {
		t.Fatal(err)
	}
	got := h.eng.sends[0]
	if got.ID != testWireID || got.Chat.String() != testChat || got.Text != "hello there" || got.ReplyTo != "msg-7" {
		t.Fatalf("engine request = %+v", got)
	}
	if resp.GetOutcome() != runnerv1.SendOutcome_SEND_OUTCOME_SENT || resp.GetMessageId() != testWireID || resp.GetChat() != testChat || resp.GetSender() != testSender {
		t.Fatalf("response = %v", resp)
	}
	if !resp.GetTimestamp().AsTime().Equal(time.Unix(1700000000, 0)) {
		t.Fatalf("timestamp = %v", resp.GetTimestamp())
	}
}

func TestSendOutcomes(t *testing.T) {
	cases := []struct {
		name     string
		sent     engine.Sent
		err      error
		outcome  runnerv1.SendOutcome
		label    string
		code     int32
		id       string
		refunded bool
	}{
		{"sent", engine.Sent{}, nil, runnerv1.SendOutcome_SEND_OUTCOME_SENT, "sent", 0, testWireID, false},
		{"rejected numeric", engine.Sent{}, &engine.RejectedError{Code: "42"}, runnerv1.SendOutcome_SEND_OUTCOME_REJECTED, "rejected", 42, "", false},
		{"rejected text code", engine.Sent{}, &engine.RejectedError{Code: "NOPE"}, runnerv1.SendOutcome_SEND_OUTCOME_REJECTED, "rejected", 0, "", false},
		{"rejected bare", engine.Sent{}, engine.ErrRejected, runnerv1.SendOutcome_SEND_OUTCOME_REJECTED, "rejected", 0, "", false},
		{"unknown", engine.Sent{}, engine.ErrOutcomeUnknown, runnerv1.SendOutcome_SEND_OUTCOME_UNKNOWN, "unknown", 0, testWireID, false},
		{"other error", engine.Sent{}, errors.New("boom"), runnerv1.SendOutcome_SEND_OUTCOME_UNKNOWN, "unknown", 0, testWireID, false},
		{"not connected", engine.Sent{}, engine.ErrNotConnected, runnerv1.SendOutcome_SEND_OUTCOME_NOT_CONNECTED, "not_connected", 0, "", true},
		{"recipient unavailable", engine.Sent{}, engine.ErrRecipientUnavailable, runnerv1.SendOutcome_SEND_OUTCOME_RECIPIENT_UNAVAILABLE, "recipient_unavailable", 0, "", true},
		{"engine busy", engine.Sent{}, engine.ErrSendBusy, runnerv1.SendOutcome_SEND_OUTCOME_BUSY, "busy", 0, "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			budget := &fakeBudget{ok: true}
			h := newHarness(t, func(o *rpc.Options) { o.Budget = budget })
			h.eng.send = func(_ context.Context, req engine.SendRequest) (engine.Sent, error) {
				if tc.err == nil {
					return engine.Sent{ID: req.ID, Chat: req.Chat, Timestamp: time.Unix(1700000001, 0)}, nil
				}
				return tc.sent, tc.err
			}
			resp, err := h.client.Send(testCtx(t), validSend())
			if err != nil {
				t.Fatal(err)
			}
			if resp.GetOutcome() != tc.outcome || resp.GetRejectionCode() != tc.code || resp.GetMessageId() != tc.id {
				t.Fatalf("response = %v", resp)
			}
			if resp.GetChat() != testChat || resp.GetSender() != testSender {
				t.Fatalf("chat/sender = %q/%q", resp.GetChat(), resp.GetSender())
			}
			reserved, refunded := budget.counts()
			if reserved != 1 || (refunded == 1) != tc.refunded || refunded > 1 {
				t.Fatalf("budget reserve=%d refund=%d", reserved, refunded)
			}
			var buf bytes.Buffer
			if err := h.reg.WriteText(&buf); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(buf.String(), `commsbroker_runner_send_total{outcome="`+tc.label+`"} 1`) {
				t.Fatalf("metrics:\n%s", buf.String())
			}
		})
	}
}

func TestSendInvalidAtTheEngineIsRefunded(t *testing.T) {
	budget := &fakeBudget{ok: true}
	h := newHarness(t, func(o *rpc.Options) { o.Budget = budget })
	h.eng.send = func(context.Context, engine.SendRequest) (engine.Sent, error) {
		return engine.Sent{}, engine.ErrInvalidSend
	}
	_, err := h.client.Send(testCtx(t), validSend())
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("err = %v", err)
	}
	if _, refunded := budget.counts(); refunded != 1 {
		t.Fatal("not refunded")
	}
}

func TestSendBudgetRefusal(t *testing.T) {
	now := time.Unix(1700000000, 0)
	budget := &fakeBudget{ok: false, retryAt: now.Add(42 * time.Second)}
	h := newHarness(t, func(o *rpc.Options) { o.Budget = budget })
	_, err := h.client.Send(testCtx(t), validSend())
	st, _ := status.FromError(err)
	if st.Code() != codes.ResourceExhausted {
		t.Fatalf("code = %v", st.Code())
	}
	var retry *errdetails.RetryInfo
	for _, d := range st.Details() {
		if r, ok := d.(*errdetails.RetryInfo); ok {
			retry = r
		}
	}
	if retry == nil || retry.GetRetryDelay().AsDuration() != 42*time.Second {
		t.Fatalf("details = %v", st.Details())
	}
	if len(h.eng.sends) != 0 {
		t.Fatal("the engine was called despite the budget")
	}
	budget.mu.Lock()
	budget.retryAt = now.Add(-time.Second)
	budget.mu.Unlock()
	_, err = h.client.Send(testCtx(t), validSend())
	st, _ = status.FromError(err)
	if len(st.Details()) != 1 || st.Details()[0].(*errdetails.RetryInfo).GetRetryDelay().AsDuration() != 0 {
		t.Fatalf("a past retry time must give a zero delay: %v", st.Details())
	}
}

func TestSendOneAtATime(t *testing.T) {
	budget := &fakeBudget{ok: true}
	h := newHarness(t, func(o *rpc.Options) { o.Budget = budget })
	entered := make(chan struct{})
	release := make(chan struct{})
	h.eng.send = func(_ context.Context, req engine.SendRequest) (engine.Sent, error) {
		close(entered)
		<-release
		return engine.Sent{ID: req.ID, Chat: req.Chat}, nil
	}
	first := make(chan *runnerv1.SendResponse, 1)
	go func() {
		resp, _ := h.client.Send(testCtx(t), validSend())
		first <- resp
	}()
	<-entered
	resp, err := h.client.Send(testCtx(t), validSend())
	if err != nil || resp.GetOutcome() != runnerv1.SendOutcome_SEND_OUTCOME_BUSY || resp.GetMessageId() != "" {
		t.Fatalf("concurrent send = %v, %v", resp, err)
	}
	close(release)
	if r := <-first; r.GetOutcome() != runnerv1.SendOutcome_SEND_OUTCOME_SENT {
		t.Fatalf("first send = %v", r)
	}
	if reserved, refunded := budget.counts(); reserved != 1 || refunded != 0 {
		t.Fatalf("a busy send touched the budget: reserve=%d refund=%d", reserved, refunded)
	}
	h.eng.mu.Lock()
	h.eng.send = nil
	h.eng.mu.Unlock()
	if resp, err := h.client.Send(testCtx(t), validSend()); err != nil || resp.GetOutcome() != runnerv1.SendOutcome_SEND_OUTCOME_SENT {
		t.Fatalf("the gate was not released: %v, %v", resp, err)
	}
	if strings.Contains(h.logs.String(), "hello there") || strings.Contains(h.logs.String(), "conv-42") {
		t.Fatal("message text or chat id was logged")
	}
}
