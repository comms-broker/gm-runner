// SPDX-License-Identifier: Apache-2.0

package suite

import (
	"sync"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const (
	sendText = "Synthetic text the conformance suite sends"
	slowSend = 3 * time.Second
)

func (w *world) sendRequest(t testing.TB) *runnerv1.SendRequest {
	return &runnerv1.SendRequest{SendId: newSendID(t), Chat: w.p.SendChat, Text: sendText}
}

func (r *Runner) mustSend(req *runnerv1.SendRequest) *runnerv1.SendResponse {
	r.t.Helper()
	resp, err := r.send(req)
	if err != nil {
		r.t.Fatalf("Send %s: %v", req.GetSendId(), err)
	}
	return resp
}

func testSend(t *testing.T, w *world) {
	t.Run("sent", func(t *testing.T) {
		t.Parallel()
		a, r, _ := w.paired(t, Plan{}, startOptions{})
		req := w.sendRequest(t)
		resp := r.mustSend(req)
		wire := WireID(w.p.Channel, req.GetSendId())
		if resp.GetOutcome() != runnerv1.SendOutcome_SEND_OUTCOME_SENT || resp.GetMessageId() != wire || resp.GetChat() != w.p.SendChat || resp.GetSender() != w.p.Self || resp.GetTimestamp() == nil {
			t.Errorf("Send = %s; want SENT with wire id %s, chat %s, sender %s and a timestamp", protojson.Format(resp), wire, w.p.SendChat, w.p.Self)
		}
		eventually(t, waitDefault, "the sent message in the inbox under its wire id", func() (bool, string) {
			for _, row := range a.envelopes(t) {
				m := row.env.GetMessage()
				if m.GetId() == wire {
					if !m.GetFromMe() || m.GetChat() != w.p.SendChat || m.GetText() != sendText {
						t.Fatalf("the sent message's row is %s; want from_me in %s with the sent text", protojson.Format(m), w.p.SendChat)
					}
					return true, ""
				}
			}
			return false, "no row with the wire id"
		})
		for _, bad := range []*runnerv1.SendRequest{
			{SendId: "snd_0123", Chat: w.p.SendChat, Text: sendText},
			{SendId: "0123456789abcdef", Chat: w.p.SendChat, Text: sendText},
			{SendId: "snd_0123456789ABCDEG", Chat: w.p.SendChat, Text: sendText},
			{SendId: newSendID(t), Chat: "", Text: sendText},
			{SendId: newSendID(t), Chat: "not a chat", Text: sendText},
			{SendId: newSendID(t), Chat: w.p.SendChat[len(w.p.Prefix):], Text: sendText},
		} {
			_, err := r.send(bad)
			wantCode(t, "Send "+protojson.Format(bad), err, codes.InvalidArgument)
		}
	})
	t.Run("busy", func(t *testing.T) {
		t.Parallel()
		_, r, _ := w.paired(t, Plan{Send: &SendPlan{Outcome: runnerv1.SendOutcome_SEND_OUTCOME_SENT, Delay: slowSend}}, startOptions{})
		var (
			wg   sync.WaitGroup
			resp [2]*runnerv1.SendResponse
			errs [2]error
		)
		for i := range resp {
			wg.Go(func() { resp[i], errs[i] = r.send(w.sendRequest(t)) })
		}
		wg.Wait()
		got := map[runnerv1.SendOutcome]int{}
		for i := range resp {
			if errs[i] != nil {
				t.Fatalf("Send: %v", errs[i])
			}
			got[resp[i].GetOutcome()]++
		}
		if got[runnerv1.SendOutcome_SEND_OUTCOME_SENT] != 1 || got[runnerv1.SendOutcome_SEND_OUTCOME_BUSY] != 1 {
			t.Errorf("two concurrent slow sends answered %v; want one SENT and one BUSY", got)
		}
		if !w.p.Capabilities.History {
			return
		}
		r.historyDuringSlowSend(t, w, slowSend)
	})
	outcomes := []struct {
		name string
		plan SendPlan
		want runnerv1.SendOutcome
	}{
		{"rejected", SendPlan{Outcome: runnerv1.SendOutcome_SEND_OUTCOME_REJECTED, Code: 463}, runnerv1.SendOutcome_SEND_OUTCOME_REJECTED},
		{"unknown", SendPlan{Outcome: runnerv1.SendOutcome_SEND_OUTCOME_UNKNOWN}, runnerv1.SendOutcome_SEND_OUTCOME_UNKNOWN},
		{"recipient unavailable", SendPlan{Outcome: runnerv1.SendOutcome_SEND_OUTCOME_RECIPIENT_UNAVAILABLE}, runnerv1.SendOutcome_SEND_OUTCOME_RECIPIENT_UNAVAILABLE},
		{"not connected", SendPlan{Outcome: runnerv1.SendOutcome_SEND_OUTCOME_NOT_CONNECTED}, runnerv1.SendOutcome_SEND_OUTCOME_NOT_CONNECTED},
	}
	for _, o := range outcomes {
		t.Run(o.name, func(t *testing.T) {
			t.Parallel()
			_, r, _ := w.paired(t, Plan{Send: &o.plan}, startOptions{})
			req := w.sendRequest(t)
			resp := r.mustSend(req)
			if resp.GetOutcome() != o.want {
				t.Fatalf("Send = %s, want %v", protojson.Format(resp), o.want)
			}
			switch o.want {
			case runnerv1.SendOutcome_SEND_OUTCOME_REJECTED:
				if resp.GetRejectionCode() != o.plan.Code {
					t.Errorf("rejection code %d, want %d", resp.GetRejectionCode(), o.plan.Code)
				}
			case runnerv1.SendOutcome_SEND_OUTCOME_UNKNOWN:
				if want := WireID(w.p.Channel, req.GetSendId()); resp.GetMessageId() != want {
					t.Errorf("UNKNOWN carries message id %q, want the wire id %s", resp.GetMessageId(), want)
				}
			default:
				if resp.GetMessageId() != "" {
					t.Errorf("%v carries message id %q", o.want, resp.GetMessageId())
				}
			}
		})
	}
	t.Run("unpaired", func(t *testing.T) {
		t.Parallel()
		a := w.account(t, accountOptions{})
		r := a.start(t, Scenario{}, startOptions{})
		if resp := r.mustSend(w.sendRequest(t)); resp.GetOutcome() != runnerv1.SendOutcome_SEND_OUTCOME_NOT_CONNECTED {
			t.Errorf("Send while unpaired = %s, want NOT_CONNECTED", protojson.Format(resp))
		}
	})
}

func (r *Runner) historyDuringSlowSend(t *testing.T, w *world, delay time.Duration) {
	deadline := time.Now().Add(waitDefault)
	for attempt := 1; ; attempt++ {
		if time.Now().After(deadline) {
			t.Fatalf("no slow Send could be seen holding the send slot within %s", waitDefault)
		}
		slow := make(chan *runnerv1.SendResponse, 1)
		began := time.Now()
		go func() {
			resp, err := r.send(w.sendRequest(t))
			if err != nil {
				t.Errorf("the slow Send: %v", err)
			}
			slow <- resp
		}()
		probe := r.mustSend(w.sendRequest(t))
		if probe.GetOutcome() != runnerv1.SendOutcome_SEND_OUTCOME_BUSY || time.Since(began) > delay/2 {
			t.Logf("attempt %d: the probing Send answered %v %s after the slow one began; trying again", attempt, probe.GetOutcome(), time.Since(began))
			<-slow
			continue
		}
		ctx, cancel := r.ctx()
		h, err := r.Client.RequestHistory(ctx, w.p.HistoryRequest)
		cancel()
		if err != nil || h.GetStatus() != runnerv1.HistoryRequestStatus_HISTORY_REQUEST_STATUS_BUSY {
			t.Errorf("RequestHistory while a slow Send holds the send slot = %v, %v; want BUSY", h.GetStatus(), err)
		}
		if resp := <-slow; resp.GetOutcome() != runnerv1.SendOutcome_SEND_OUTCOME_SENT {
			t.Errorf("the slow Send answered %s, want SENT", protojson.Format(resp))
		}
		return
	}
}

func wantBudgetRefusal(t testing.TB, what string, err error) {
	t.Helper()
	st, _ := status.FromError(err)
	if st.Code() != codes.ResourceExhausted {
		t.Errorf("%s: %v, want RESOURCE_EXHAUSTED", what, err)
		return
	}
	for _, d := range st.Details() {
		if ri, ok := d.(*errdetails.RetryInfo); ok && ri.GetRetryDelay().AsDuration() > 0 {
			return
		}
	}
	t.Errorf("%s: RESOURCE_EXHAUSTED without a RetryInfo detail: %v", what, st.Details())
}

func testSendBudget(t *testing.T, w *world) {
	env := map[string]string{"CB_SEND_BUDGET_PER_MINUTE": "2"}
	a, r, sc := w.paired(t, Plan{}, startOptions{env: env})
	for i := range 2 {
		if resp := r.mustSend(w.sendRequest(t)); resp.GetOutcome() != runnerv1.SendOutcome_SEND_OUTCOME_SENT {
			t.Fatalf("send %d inside the budget = %s", i+1, protojson.Format(resp))
		}
	}
	_, err := r.send(w.sendRequest(t))
	wantBudgetRefusal(t, "the third send in a minute", err)
	r.stop()
	again := a.start(t, sc, startOptions{env: env})
	again.waitConnected(connectTimeout)
	_, err = again.send(w.sendRequest(t))
	wantBudgetRefusal(t, "a send after a restart on the same database", err)
}
