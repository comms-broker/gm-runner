package app

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/comms-broker/gm-runner/internal/events"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/rpc"
	"github.com/comms-broker/gm-runner/internal/testdb"
)

func TestStartsUnpairedWithOneStateEvent(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	in := e.start()
	in.waitState(runnerv1.EngineState_ENGINE_STATE_UNPAIRED, 0)
	eventually(t, "the engine.state event", func() bool { return len(e.busEntries(events.TypeEngineState)) > 0 })
	time.Sleep(300 * time.Millisecond)
	states := e.busEntries(events.TypeEngineState)
	if len(states) != 1 || !strings.Contains(states[0].Detail, `"unpaired"`) || states[0].Source != events.Source || states[0].EventBusName != testBus {
		t.Fatalf("engine.state events before the drain: %+v", states)
	}
	if e.deviceRows() != 0 || len(e.inbox()) != 0 {
		t.Fatal("an unpaired start wrote rows")
	}
	if err := in.stop(); err != nil {
		t.Fatalf("Run = %v", err)
	}
	if e.count("SELECT count(*) FROM runner_leases WHERE account_id = $1 AND renewed_at = '-infinity'", e.acct.AccountID) != 1 {
		t.Fatal("the lease was not released after a clean drain")
	}
}

func TestBearerTokenIsRequired(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	in := e.start()
	for name, md := range map[string]metadata.MD{
		"missing": nil,
		"wrong":   metadata.Pairs("authorization", "Bearer "+strings.Repeat("x", len(testToken))),
		"scheme":  metadata.Pairs("authorization", "Basic "+testToken),
	} {
		ctx := metadata.NewOutgoingContext(t.Context(), md)
		if _, err := in.client.GetState(ctx, &runnerv1.GetStateRequest{}); status.Code(err) != codes.Unauthenticated {
			t.Errorf("%s token: %v", name, err)
		}
	}
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
}

func TestVersionAndSourceOverHTTP(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	in := e.start()
	v, err := in.client.Version(in.ctx(), &runnerv1.VersionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if v.GetEngine() != EngineNameFake || v.GetSourceUrl() != rpc.SourceURL || v.GetLicense() != "AGPL-3.0-or-later" {
		t.Fatalf("Version = %v", v)
	}
	resp := in.get("/version")
	body, _ := io.ReadAll(resp.Body)
	var got runnerv1.VersionResponse
	if err := protojson.Unmarshal(body, &got); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("/version = %d %s: %v", resp.StatusCode, body, err)
	}
	if got.GetVersion() != v.GetVersion() || got.GetCommit() != v.GetCommit() || got.GetEngine() != v.GetEngine() || got.GetSourceUrl() != v.GetSourceUrl() || got.GetProtocolVersion() != v.GetProtocolVersion() {
		t.Fatalf("/version %v differs from the Version RPC %v", &got, v)
	}
	src := in.get("/source")
	if src.StatusCode/100 != 3 || src.Header.Get("Location") != rpc.SourceURL {
		t.Fatalf("/source = %d %q", src.StatusCode, src.Header.Get("Location"))
	}
	if h := in.get("/healthz"); h.StatusCode != http.StatusOK {
		t.Fatalf("/healthz = %d", h.StatusCode)
	}
	m := in.get("/metrics")
	text, _ := io.ReadAll(m.Body)
	for _, name := range []string{"commsbroker_runner_starts_total 1", "commsbroker_runner_inbox_backlog", "commsbroker_runner_engine_state", "commsbroker_runner_paired 0"} {
		if !strings.Contains(string(text), name) {
			t.Errorf("/metrics lacks %s", name)
		}
	}
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
}

func TestQRPairing(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.script(map[string]any{"qr_refreshes": 2, "pair": map[string]any{"outcome": "success", "delay_ms": 600}, "steps": []any{}})
	in := e.start()
	in.waitState(runnerv1.EngineState_ENGINE_STATE_UNPAIRED, 0)
	got := in.pairQR()
	var payloads []string
	for _, r := range got[:len(got)-1] {
		if r.GetQr() == nil || r.GetQr().GetPayload() == "" || r.GetQr().GetExpiresAt() == nil {
			t.Fatalf("pair stream: %v", got)
		}
		payloads = append(payloads, r.GetQr().GetPayload())
	}
	if len(payloads) != 3 || payloads[0] == payloads[1] || payloads[1] == payloads[2] {
		t.Fatalf("QR payloads %v", payloads)
	}
	last := got[len(got)-1]
	if last.GetSucceeded() == nil || last.GetSucceeded().GetIdentity() == "" {
		t.Fatalf("pair outcome %v", last)
	}
	in.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	eventually(t, "pairing.succeeded on the bus", func() bool { return len(e.busEntries(events.TypePairingSucceeded)) == 1 })
	if n := len(e.busEntries(events.TypePairingQR)); n < 1 {
		t.Fatalf("pairing.qr events: %d", n)
	}
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
	secrets := append([]string{}, payloads...)
	for _, p := range payloads {
		secrets = append(secrets, strings.TrimPrefix(p, "fake-qr:"))
	}
	assertNowhere(t, e, in, secrets...)
	if e.count("SELECT count(*) FROM device_store WHERE account_id = $1 AND position('fake'::bytea in value) > 0", e.acct.AccountID) != 0 {
		t.Fatal("the session is stored in the clear")
	}
}

func TestGoogleAccountPairing(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.script(map[string]any{"pair": map[string]any{"outcome": "success", "delay_ms": 300}, "steps": []any{}})
	in := e.start()
	in.waitState(runnerv1.EngineState_ENGINE_STATE_UNPAIRED, 0)
	cookies := map[string]string{"SID": "cookie-sid-value-7f3a", "HSID": "cookie-hsid-value-9b2c", "SSID": "cookie-ssid-value-1d4e"}
	stream, err := in.client.Pair(in.ctx(), &runnerv1.PairRequest{Method: runnerv1.PairMethod_PAIR_METHOD_GOOGLE_ACCOUNT, ExpectedNumber: testdb.DefaultNumber, GoogleCookies: cookies})
	if err != nil {
		t.Fatal(err)
	}
	got := recvAll(t, stream)
	if len(got) != 2 || got[0].GetConfirmation().GetEmoji() == "" || got[1].GetSucceeded() == nil {
		t.Fatalf("pair stream: %v", got)
	}
	in.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
	secrets := []string{got[0].GetConfirmation().GetEmoji()}
	for _, v := range cookies {
		secrets = append(secrets, v)
	}
	assertNowhere(t, e, in, secrets...)
}

func TestSecondPairWhileOneRunsIsInProgress(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.script(map[string]any{"qr_refreshes": 1, "pair": map[string]any{"outcome": "success", "delay_ms": 2000}, "steps": []any{}})
	in := e.start()
	in.waitState(runnerv1.EngineState_ENGINE_STATE_UNPAIRED, 0)
	first, err := in.client.Pair(in.ctx(), &runnerv1.PairRequest{Method: runnerv1.PairMethod_PAIR_METHOD_QR, ExpectedNumber: testdb.DefaultNumber})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := first.Recv(); err != nil || r.GetQr() == nil {
		t.Fatalf("first stream: %v %v", r, err)
	}
	second := in.pairQR()
	if len(second) != 1 || second[0].GetRejected().GetReason() != runnerv1.PairRejection_PAIR_REJECTION_IN_PROGRESS {
		t.Fatalf("second Pair = %v", second)
	}
	rest := recvAll(t, first)
	if len(rest) != 2 || rest[0].GetQr() == nil || rest[1].GetSucceeded() == nil {
		t.Fatalf("the first pairing was disturbed: %v", rest)
	}
	already := in.pairQR()
	if len(already) != 1 || already[0].GetRejected().GetReason() != runnerv1.PairRejection_PAIR_REJECTION_ALREADY_PAIRED {
		t.Fatalf("Pair on a paired runner = %v", already)
	}
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
}

func TestOwnerMismatchIsRejected(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.script(map[string]any{"account": "+15550100999", "pair": map[string]any{"outcome": "success", "delay_ms": 100}, "steps": []any{}})
	in := e.start()
	in.waitState(runnerv1.EngineState_ENGINE_STATE_UNPAIRED, 0)
	got := in.pairQR()
	if last := got[len(got)-1]; last.GetRejected().GetReason() != runnerv1.PairRejection_PAIR_REJECTION_OWNER_MISMATCH {
		t.Fatalf("pair stream %v", got)
	}
	in.waitState(runnerv1.EngineState_ENGINE_STATE_UNPAIRED, 0)
	eventually(t, "the device store to be emptied", func() bool { return e.deviceRows() == 0 })
	eventually(t, "pairing.rejected on the bus", func() bool {
		for _, en := range e.busEntries(events.TypePairingRejected) {
			if strings.Contains(en.Detail, "owner_mismatch") {
				return true
			}
		}
		return false
	})
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
	if e.deviceRows() != 0 {
		t.Fatal("the drain stored the rejected session")
	}
	assertNowhere(t, e, in, "15550100999", "5550100999")
}

func assertNowhere(t *testing.T, e *env, in *instance, secrets ...string) {
	t.Helper()
	logs := in.logs()
	var bus strings.Builder
	for _, en := range e.aws.Entries() {
		b, _ := json.Marshal(en)
		bus.Write(b)
	}
	kms, _ := json.Marshal(e.aws.KMSCalls())
	for _, s := range secrets {
		if s == "" {
			continue
		}
		if strings.Contains(logs, s) {
			t.Errorf("the logs carry %q", s)
		}
		if strings.Contains(bus.String(), s) || strings.Contains(string(kms), s) {
			t.Errorf("an AWS request carries %q", s)
		}
	}
}
