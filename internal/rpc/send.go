package rpc

import (
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"math/big"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const (
	MaxSendText     = 65536
	sendIDPrefix    = "snd_"
	sendIDHexDigits = 16
	wireIDPrefix    = "tmp_"
	wireIDDigits    = 12
	wireIDDomain    = "commsbroker/send-id/v1"
	maxQuoteIDLen   = 128
)

const (
	OutcomeSent                 = "sent"
	OutcomeRejected             = "rejected"
	OutcomeUnknown              = "unknown"
	OutcomeNotConnected         = "not_connected"
	OutcomeRecipientUnavailable = "recipient_unavailable"
	OutcomeBusy                 = "busy"
	OutcomeInvalid              = "invalid"
	OutcomeBudgetExhausted      = "budget_exhausted"
)

func WireID(sendID string) string {
	h := sha256.New()
	h.Write([]byte(wireIDDomain))
	h.Write([]byte{0})
	h.Write([]byte(sendID))
	digits := new(big.Int).SetBytes(h.Sum(nil)).String()
	if len(digits) < wireIDDigits {
		digits = strings.Repeat("0", wireIDDigits-len(digits)) + digits
	}
	return wireIDPrefix + digits[:wireIDDigits]
}

func ValidSendID(s string) bool {
	hex, ok := strings.CutPrefix(s, sendIDPrefix)
	if !ok || len(hex) != sendIDHexDigits {
		return false
	}
	for i := 0; i < len(hex); i++ {
		c := hex[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

type sendGate struct{ busy atomic.Bool }

func (g *sendGate) enter() bool { return g.busy.CompareAndSwap(false, true) }
func (g *sendGate) leave()      { g.busy.Store(false) }

func (s *service) Send(ctx context.Context, req *runnerv1.SendRequest) (*runnerv1.SendResponse, error) {
	er, err := s.sendRequest(req)
	if err != nil {
		s.opts.Metrics.SendOutcome(OutcomeInvalid)
		return nil, err
	}
	resp := &runnerv1.SendResponse{Chat: er.Chat.String(), Sender: s.self}
	if !s.sending.enter() {
		return s.sendAnswer(resp, runnerv1.SendOutcome_SEND_OUTCOME_BUSY, OutcomeBusy), nil
	}
	defer s.sending.leave()
	if b := s.opts.Budget; b != nil {
		now := s.opts.Now()
		if ok, retryAt := b.Reserve(now); !ok {
			s.opts.Metrics.SendOutcome(OutcomeBudgetExhausted)
			return nil, budgetError(retryAt.Sub(now))
		}
	}
	sent, err := s.opts.Engine.Send(ctx, er)
	switch {
	case err == nil:
		resp.MessageId = er.ID
		if sent.ID != "" {
			resp.MessageId = sent.ID
		}
		if !sent.Chat.IsZero() {
			resp.Chat = sent.Chat.String()
		}
		ts := sent.Timestamp
		if ts.IsZero() {
			ts = s.opts.Now()
		}
		resp.Timestamp = timestamppb.New(ts)
		return s.sendAnswer(resp, runnerv1.SendOutcome_SEND_OUTCOME_SENT, OutcomeSent), nil
	case errors.Is(err, engine.ErrRejected):
		resp.RejectionCode = rejectionCode(engine.RejectionCode(err))
		return s.sendAnswer(resp, runnerv1.SendOutcome_SEND_OUTCOME_REJECTED, OutcomeRejected), nil
	case errors.Is(err, engine.ErrNotConnected):
		s.refund()
		return s.sendAnswer(resp, runnerv1.SendOutcome_SEND_OUTCOME_NOT_CONNECTED, OutcomeNotConnected), nil
	case errors.Is(err, engine.ErrRecipientUnavailable):
		s.refund()
		return s.sendAnswer(resp, runnerv1.SendOutcome_SEND_OUTCOME_RECIPIENT_UNAVAILABLE, OutcomeRecipientUnavailable), nil
	case errors.Is(err, engine.ErrSendBusy):
		s.refund()
		return s.sendAnswer(resp, runnerv1.SendOutcome_SEND_OUTCOME_BUSY, OutcomeBusy), nil
	case errors.Is(err, engine.ErrInvalidSend):
		s.refund()
		s.opts.Metrics.SendOutcome(OutcomeInvalid)
		return nil, status.Error(codes.InvalidArgument, "the engine refused the send request")
	}
	resp.MessageId = er.ID
	return s.sendAnswer(resp, runnerv1.SendOutcome_SEND_OUTCOME_UNKNOWN, OutcomeUnknown), nil
}

func (s *service) sendAnswer(resp *runnerv1.SendResponse, outcome runnerv1.SendOutcome, label string) *runnerv1.SendResponse {
	resp.Outcome = outcome
	s.opts.Metrics.SendOutcome(label)
	s.opts.Logger.Info("send answered", slog.String("event", "send"), slog.String("outcome", label))
	return resp
}

func (s *service) refund() {
	if b := s.opts.Budget; b != nil {
		b.Refund(s.opts.Now())
	}
}

func (s *service) sendRequest(req *runnerv1.SendRequest) (engine.SendRequest, error) {
	if !ValidSendID(req.GetSendId()) {
		return engine.SendRequest{}, status.Error(codes.InvalidArgument, "send_id must be snd_ and 16 lowercase hexadecimal digits")
	}
	chat, err := engine.ParseChatID(req.GetChat())
	if err != nil {
		return engine.SendRequest{}, status.Error(codes.InvalidArgument, "chat is not a canonical gm chat id")
	}
	text := req.GetText()
	if strings.TrimSpace(text) == "" || len(text) > MaxSendText || !utf8.ValidString(text) {
		return engine.SendRequest{}, status.Error(codes.InvalidArgument, "text must be non-empty valid UTF-8 of at most 65536 bytes")
	}
	out := engine.SendRequest{ID: WireID(req.GetSendId()), Chat: chat, Text: text}
	if q := req.GetQuote(); q != nil {
		if !validQuoteID(q.GetMessageId()) {
			return engine.SendRequest{}, status.Error(codes.InvalidArgument, "quote.message_id is invalid")
		}
		out.ReplyTo = q.GetMessageId()
	}
	return out, nil
}

func validQuoteID(s string) bool {
	if s == "" || len(s) > maxQuoteIDLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] <= ' ' || s[i] > '~' {
			return false
		}
	}
	return true
}

func rejectionCode(code string) int32 {
	n, err := strconv.ParseInt(code, 10, 32)
	if err != nil {
		return 0
	}
	return int32(n)
}

func budgetError(delay time.Duration) error {
	if delay < 0 {
		delay = 0
	}
	st := status.New(codes.ResourceExhausted, "the send budget is exhausted")
	if detailed, err := st.WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(delay)}); err == nil {
		st = detailed
	}
	return st.Err()
}
