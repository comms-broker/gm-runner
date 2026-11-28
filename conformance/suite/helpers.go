// SPDX-License-Identifier: Apache-2.0

package suite

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const (
	pairTimeout    = 60 * time.Second
	connectTimeout = 60 * time.Second
)

type pairResult struct {
	secrets []string
	kinds   []string
	final   *runnerv1.PairResponse
	err     error
}

func (p pairResult) succeeded() bool { return p.final.GetSucceeded() != nil }

func (p pairResult) rejection() runnerv1.PairRejection { return p.final.GetRejected().GetReason() }

func (p pairResult) String() string {
	if p.err != nil {
		return "error " + p.err.Error()
	}
	return fmt.Sprintf("parts %v, final %s", p.kinds, protojson.Format(p.final))
}

func (r *Runner) pairRequest(method runnerv1.PairMethod, number string) *runnerv1.PairRequest {
	req, secrets := r.a.w.p.pairRequest(method, number)
	r.a.addSensitive(secrets...)
	return req
}

func (r *Runner) pairStream(ctx context.Context, req *runnerv1.PairRequest, onSecret func()) pairResult {
	var res pairResult
	stream, err := r.Client.Pair(ctx, req)
	if err != nil {
		res.err = err
		return res
	}
	for {
		msg, err := stream.Recv()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				res.err = err
			}
			return res
		}
		switch ev := msg.GetEvent().(type) {
		case *runnerv1.PairResponse_Code:
			res.kinds = append(res.kinds, "code")
			res.secrets = append(res.secrets, ev.Code.GetCode(), strings.ReplaceAll(ev.Code.GetCode(), "-", ""))
		case *runnerv1.PairResponse_Qr:
			res.kinds = append(res.kinds, "qr")
			res.secrets = append(res.secrets, ev.Qr.GetPayload())
		case *runnerv1.PairResponse_Confirmation:
			res.kinds = append(res.kinds, "confirmation")
			res.secrets = append(res.secrets, ev.Confirmation.GetEmoji())
		case *runnerv1.PairResponse_Succeeded, *runnerv1.PairResponse_Rejected:
			res.final = msg
			r.a.addSensitive(res.secrets...)
			return res
		default:
			res.err = fmt.Errorf("pair stream carried an empty response")
			return res
		}
		r.a.addSensitive(res.secrets...)
		if onSecret != nil {
			onSecret()
			onSecret = nil
		}
	}
}

func (r *Runner) pairWith(req *runnerv1.PairRequest) pairResult {
	ctx, cancel := r.streamCtx()
	defer cancel()
	return r.pairStream(ctx, req, nil)
}

func (r *Runner) pair() pairResult {
	r.t.Helper()
	p := r.a.w.p
	res := r.pairWith(r.pairRequest(p.PairMethod, r.a.Number))
	if res.err != nil || !res.succeeded() {
		r.t.Fatalf("pair runner %s: %s", r.name, res)
	}
	return res
}

func (w *world) paired(t *testing.T, plan Plan, o startOptions) (*Account, *Runner, Scenario) {
	t.Helper()
	a := w.account(t, accountOptions{})
	sc := w.p.Script(plan)
	r := a.start(t, sc, o)
	r.pair()
	a.waitEvent(t, connectTimeout, "engine.state connected after pairing", isState("connected", ""))
	return a, r, sc
}

func codeOf(err error) codes.Code { return status.Code(err) }

func wantCode(t testing.TB, what string, err error, want codes.Code) {
	t.Helper()
	if got := codeOf(err); got != want {
		t.Errorf("%s: status %v (%v), want %v", what, got, err, want)
	}
}

type openedRow struct {
	inboxRow
	env *runnerv1.InboxEnvelope
}

func (a *Account) openRows(t testing.TB, rows []inboxRow) []openedRow {
	t.Helper()
	out := make([]openedRow, 0, len(rows))
	for _, row := range rows {
		if row.Tenant != a.Tenant || row.Account != a.ID {
			t.Fatalf("inbox row %d of account %s carries tenant %s and account %s", row.Seq, a.ID, row.Tenant, row.Account)
		}
		env, err := OpenEnvelope(a.Master, a.Tenant, a.ID, row.Payload)
		if err != nil {
			t.Fatalf("inbox row %d of account %s does not open with the account's inbox-seal subkey: %v", row.Seq, a.ID, err)
		}
		if env.GetV() != 1 || env.GetEvent() == nil {
			t.Fatalf("inbox row %d of account %s holds an envelope with v=%d and event %T", row.Seq, a.ID, env.GetV(), env.GetEvent())
		}
		out = append(out, openedRow{inboxRow: row, env: env})
	}
	return out
}

func (a *Account) envelopes(t testing.TB) []openedRow {
	t.Helper()
	return a.openRows(t, a.rows(t, 0))
}

func (w *world) sameEnvelope(got, want *runnerv1.InboxEnvelope) bool {
	if w.p.SameEnvelope != nil {
		return w.p.SameEnvelope(got, want)
	}
	return proto.Equal(got, want)
}

func (w *world) checkEnvelopes(t testing.TB, got []openedRow, want []*runnerv1.InboxEnvelope) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%d inbox rows, want %d", len(got), len(want))
	}
	for i := range min(len(got), len(want)) {
		if !w.sameEnvelope(got[i].env, want[i]) {
			t.Errorf("inbox row %d (seq %d):\n got %s\nwant %s", i, got[i].Seq, protojson.Format(got[i].env), protojson.Format(want[i]))
		}
	}
}

func (r *Runner) send(req *runnerv1.SendRequest) (*runnerv1.SendResponse, error) {
	r.a.addSensitive(req.GetText(), WireID(r.a.w.p.Channel, req.GetSendId()))
	ctx, cancel := r.ctx()
	defer cancel()
	return r.Client.Send(ctx, req)
}

func newSendID(t testing.TB) string { return "snd_" + randomHex(t, 8) }
