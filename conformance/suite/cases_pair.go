// SPDX-License-Identifier: Apache-2.0

package suite

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

var eventID = regexp.MustCompile(`^evt_[0-9a-f]{32}$`)

func testAuth(t *testing.T, w *world) {
	a := w.account(t, accountOptions{})
	r := a.start(t, Scenario{}, startOptions{})
	tokens := map[string][]string{
		"without a token":      nil,
		"with a malformed one": {"authorization", "Token " + a.Token},
		"with an empty bearer": {"authorization", "Bearer "},
		"with a wrong token":   {"authorization", "Bearer " + RunnerToken([]byte("another cell secret"), a.ID)},
	}
	calls := map[string]func(ctx context.Context) error{
		"Pair": func(ctx context.Context) error {
			s, err := r.Client.Pair(ctx, r.pairRequest(w.p.PairMethod, a.Number))
			if err != nil {
				return err
			}
			_, err = s.Recv()
			return err
		},
		"Connect": func(ctx context.Context) error {
			_, err := r.Client.Connect(ctx, &runnerv1.ConnectRequest{})
			return err
		},
		"Reconnect": func(ctx context.Context) error {
			_, err := r.Client.Reconnect(ctx, &runnerv1.ReconnectRequest{})
			return err
		},
		"Logout": func(ctx context.Context) error { _, err := r.Client.Logout(ctx, &runnerv1.LogoutRequest{}); return err },
		"Send": func(ctx context.Context) error {
			_, err := r.Client.Send(ctx, &runnerv1.SendRequest{SendId: newSendID(t), Chat: w.p.SendChat, Text: "unauthenticated"})
			return err
		},
		"RequestHistory": func(ctx context.Context) error {
			_, err := r.Client.RequestHistory(ctx, &runnerv1.RequestHistoryRequest{Chat: w.p.SendChat, Count: 1})
			return err
		},
		"FetchMedia": func(ctx context.Context) error {
			s, err := r.Client.FetchMedia(ctx, &runnerv1.FetchMediaRequest{MessageId: "x", Chat: w.p.SendChat, Descriptor_: []byte("x")})
			if err != nil {
				return err
			}
			_, err = s.Recv()
			return err
		},
		"GetState": func(ctx context.Context) error {
			_, err := r.Client.GetState(ctx, &runnerv1.GetStateRequest{})
			return err
		},
		"Version": func(ctx context.Context) error {
			_, err := r.Client.Version(ctx, &runnerv1.VersionRequest{})
			return err
		},
	}
	for _, name := range slices.Sorted(maps.Keys(calls)) {
		for _, variant := range slices.Sorted(maps.Keys(tokens)) {
			ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
			if md := tokens[variant]; md != nil {
				ctx = metadata.AppendToOutgoingContext(ctx, md...)
			}
			wantCode(t, name+" "+variant, calls[name](ctx), codes.Unauthenticated)
			cancel()
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()
	resp, err := healthpb.NewHealthClient(r.conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("grpc.health.v1.Health/Check without a token: %v", err)
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("health status %v, want SERVING", resp.GetStatus())
	}
	if st, err := r.state(); err != nil || st.GetState() != runnerv1.EngineState_ENGINE_STATE_UNPAIRED {
		t.Errorf("after the refused calls the state is %s, %v; want unpaired", describeStatus(st), err)
	}
}

func testVersion(t *testing.T, w *world) {
	a := w.account(t, accountOptions{})
	r := a.start(t, Scenario{}, startOptions{})
	ctx, cancel := r.ctx()
	defer cancel()
	v, err := r.Client.Version(ctx, &runnerv1.VersionRequest{})
	if err != nil {
		t.Fatalf("Version: %v", err)
	}
	code, body, err := r.get("/version")
	if err != nil || code != 200 {
		t.Fatalf("GET /version = %d, %v", code, err)
	}
	httpV := &runnerv1.VersionResponse{}
	if err := protojson.Unmarshal([]byte(body), httpV); err != nil {
		t.Fatalf("GET /version is not the JSON form of VersionResponse: %v: %s", err, body)
	}
	if !proto.Equal(v, httpV) {
		t.Errorf("Version RPC %s and GET /version %s disagree", protojson.Format(v), protojson.Format(httpV))
	}
	if v.GetChannel() != w.p.Channel || v.GetEngine() != w.p.Engine || v.GetLicense() != w.p.License || v.GetSourceUrl() != w.p.SourceURL {
		t.Errorf("Version = %s; want channel %v, engine %q, licence %q, source %q", protojson.Format(v), w.p.Channel, w.p.Engine, w.p.License, w.p.SourceURL)
	}
	if v.GetVersion() == "" || v.GetProtocolVersion() == "" {
		t.Errorf("Version = %s; the build and protocol versions must be set", protojson.Format(v))
	}
	if code, _, err := r.get("/healthz"); err != nil || code != 200 {
		t.Errorf("GET /healthz = %d, %v; want 200", code, err)
	}
	m := r.metrics()
	for _, name := range []string{"commsbroker_runner_connected", "commsbroker_runner_paired"} {
		if _, ok := m[name]; !ok {
			t.Errorf("GET /metrics does not expose %s", name)
		}
	}
}

func checkEnvelopeFields(t testing.TB, a *Account, evs []event) {
	t.Helper()
	for _, e := range evs {
		if e.Source != eventSource || e.Bus != busName || e.DetailType != e.GetType() || !eventID.MatchString(e.GetId()) || e.GetTenantId() != a.Tenant || e.GetTime() == nil {
			t.Errorf("event %s: source %q, bus %q, detail-type %q; want %q on %q with the type as detail-type, an evt_ id, the tenant and a time",
				protojson.Format(e.Event), e.Source, e.Bus, e.DetailType, eventSource, busName)
		}
	}
}

func testStartsUnpaired(t *testing.T, w *world) {
	a := w.account(t, accountOptions{})
	r := a.start(t, Scenario{}, startOptions{})
	st := r.waitState(waitDefault, runnerv1.EngineState_ENGINE_STATE_UNPAIRED, 0)
	if st.GetPaired() || st.GetIdentity() != "" || st.GetAcceptingSends() {
		t.Errorf("unpaired status %s claims a device", describeStatus(st))
	}
	a.waitEvent(t, waitDefault, "the engine.state event after start", isState("unpaired", ""))
	holds(t, 2*time.Second, "exactly one engine.state event and an empty store", func() (bool, string) {
		evs := a.events(t)
		return len(evs) == 1 && a.deviceRows(t) == 0 && a.inboxCount(t) == 0, describeEvents(evs)
	})
	checkEnvelopeFields(t, a, a.events(t))
}

func indexOf(evs []event, from int, match func(event) bool) int {
	for i := from; i < len(evs); i++ {
		if match(evs[i]) {
			return i
		}
	}
	return -1
}

func testPair(t *testing.T, w *world) {
	a := w.account(t, accountOptions{})
	sc := w.p.Script(Plan{Steps: []Step{{Messages: 3}}})
	r := a.start(t, sc, startOptions{})
	res := r.pair()
	if len(res.secrets) == 0 || res.secrets[0] == "" {
		t.Fatalf("the pair stream carried no secret before succeeding: %s", res)
	}
	if w.p.SecretPattern != nil && !w.p.SecretPattern.MatchString(res.secrets[0]) {
		t.Errorf("pairing secret %q does not match the channel's format %s", res.secrets[0], w.p.SecretPattern)
	}
	if got := res.final.GetSucceeded().GetIdentity(); got != w.p.Identity {
		t.Errorf("PairingSucceeded.identity = %q, want %q", got, w.p.Identity)
	}
	st := r.waitConnected(connectTimeout)
	if !st.GetPaired() || st.GetIdentity() != w.p.Identity {
		t.Errorf("connected status %s, want paired with identity %q", describeStatus(st), w.p.Identity)
	}
	var evs []event
	eventually(t, waitDefault, "pairing and connected events in order", func() (bool, string) {
		evs = a.events(t)
		i := indexOf(evs, 0, func(e event) bool { return e.DetailType == w.p.SecretEvent })
		j := indexOf(evs, max(i, 0), func(e event) bool { return e.DetailType == "pairing.succeeded" })
		k := indexOf(evs, max(j, 0), isState("connected", ""))
		return i >= 0 && j > i && k > j, describeEvents(evs)
	})
	checkEnvelopeFields(t, a, evs)
	for _, s := range res.secrets {
		for _, e := range w.aws.Entries() {
			if strings.Contains(e.Detail, s) {
				t.Errorf("the pairing secret appears in event %s", e.Detail)
			}
		}
		if w.bodies.contains(s) {
			t.Errorf("the pairing secret appears in a recorded AWS request")
		}
	}
	a.waitRows(t, waitDefault, len(sc.Inbox))
	checkDeviceStore(t, a)
}

func checkDeviceStore(t testing.TB, a *Account) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), sqlTimeout)
	defer cancel()
	rows, err := a.w.super.Query(ctx, `SELECT tenant_id, account_id, bucket, key, value FROM device_store WHERE account_id = $1`, a.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var tenant, account, bucket string
		var key, value []byte
		if err := rows.Scan(&tenant, &account, &bucket, &key, &value); err != nil {
			t.Fatal(err)
		}
		n++
		if tenant != a.Tenant || account != a.ID {
			t.Errorf("device_store row of account %s carries tenant %s and account %s", a.ID, tenant, account)
		}
		if len(key) != 32 || len(value) < 33 || value[0] != 0x01 || !bytes.Equal(value[1:5], KeyID(a.Master)) {
			t.Errorf("device_store row %s/%x: key of %d bytes, value starting %x; want a 32-byte key and a value 0x01 || key id %x", bucket, key, len(key), value[:min(5, len(value))], KeyID(a.Master))
			continue
		}
		if _, err := Open(a.Master, LabelDeviceStore, a.Tenant, a.ID, value); err != nil {
			t.Errorf("device_store value %s/%x does not open with the device-store subkey: %v", bucket, key, err)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if n == 0 {
		t.Errorf("device_store holds no rows for paired account %s", a.ID)
	}
}

func (a *Account) waitEmptyStore(t testing.TB) {
	t.Helper()
	eventually(t, waitDefault, "an empty device_store", func() (bool, string) {
		n := a.deviceRows(t)
		return n == 0, fmt.Sprintf("%d rows", n)
	})
}

func testOwnerMismatch(t *testing.T, w *world) {
	a := w.account(t, accountOptions{})
	r := a.start(t, w.p.Script(Plan{Pair: PairPlan{OtherNumber: true}, Steps: []Step{{Messages: 2}}}), startOptions{})
	res := r.pairWith(r.pairRequest(w.p.PairMethod, a.Number))
	if res.err != nil || res.rejection() != runnerv1.PairRejection_PAIR_REJECTION_OWNER_MISMATCH {
		t.Fatalf("pairing a phone with another number: %s; want rejected(OWNER_MISMATCH)", res)
	}
	a.waitEvent(t, waitDefault, "pairing.rejected owner_mismatch", func(e event) bool {
		return e.DetailType == "pairing.rejected" && e.GetPairingRejected().GetReason() == "owner_mismatch"
	})
	r.waitState(waitDefault, runnerv1.EngineState_ENGINE_STATE_UNPAIRED, 0)
	a.waitEmptyStore(t)
	if n := a.inboxCount(t); n != 0 {
		t.Errorf("the inbox holds %d rows after an owner mismatch", n)
	}
}

func testPairRefusals(t *testing.T, w *world) {
	t.Run("on one runner", func(t *testing.T) {
		t.Parallel()
		a := w.account(t, accountOptions{})
		r := a.start(t, w.p.Script(Plan{Pair: PairPlan{Delay: 3 * time.Second}, Steps: []Step{{Messages: 1}}}), startOptions{})
		a.addSensitive(w.p.WrongNumber)
		res := r.pairWith(r.pairRequest(w.p.PairMethod, w.p.WrongNumber))
		wantCode(t, "Pair with another expected_number", res.err, codes.FailedPrecondition)
		res = r.pairWith(r.pairRequest(w.p.UnsupportedPairMethod, a.Number))
		if res.err != nil || res.rejection() != runnerv1.PairRejection_PAIR_REJECTION_UNSUPPORTED_METHOD {
			t.Errorf("Pair with method %v: %s; want rejected(UNSUPPORTED_METHOD)", w.p.UnsupportedPairMethod, res)
		}
		first := make(chan pairResult, 1)
		secret := make(chan struct{})
		go func() {
			ctx, cancel := r.streamCtx()
			defer cancel()
			first <- r.pairStream(ctx, r.pairRequest(w.p.PairMethod, a.Number), func() { close(secret) })
		}()
		select {
		case <-secret:
		case res := <-first:
			t.Fatalf("the first Pair ended before it carried a secret: %s", res)
		case <-time.After(pairTimeout):
			t.Fatalf("the first Pair carried no secret within %s", pairTimeout)
		}
		second := r.pairWith(r.pairRequest(w.p.PairMethod, a.Number))
		if second.err != nil || second.rejection() != runnerv1.PairRejection_PAIR_REJECTION_IN_PROGRESS {
			t.Errorf("a second Pair while one runs: %s; want rejected(IN_PROGRESS)", second)
		}
		if res := <-first; res.err != nil || !res.succeeded() {
			t.Errorf("the first Pair was disturbed by the second: %s", res)
		}
		r.waitConnected(connectTimeout)
		again := r.pairWith(r.pairRequest(w.p.PairMethod, a.Number))
		if again.err != nil || again.rejection() != runnerv1.PairRejection_PAIR_REJECTION_ALREADY_PAIRED || len(again.kinds) != 0 {
			t.Errorf("Pair on a paired runner: %s; want rejected(ALREADY_PAIRED) at once", again)
		}
	})
	t.Run("cancelled", func(t *testing.T) {
		t.Parallel()
		a := w.account(t, accountOptions{})
		r := a.start(t, w.p.Script(Plan{Pair: PairPlan{Delay: 20 * time.Second}}), startOptions{})
		ctx, cancel := r.streamCtx()
		res := r.pairStream(ctx, r.pairRequest(w.p.PairMethod, a.Number), cancel)
		cancel()
		if res.final != nil {
			t.Fatalf("the cancelled Pair ended with %s", res)
		}
		a.waitEvent(t, waitDefault, "pairing.rejected cancelled", func(e event) bool {
			return e.DetailType == "pairing.rejected" && e.GetPairingRejected().GetReason() == "cancelled"
		})
		r.waitState(waitDefault, runnerv1.EngineState_ENGINE_STATE_UNPAIRED, 0)
		if n := a.deviceRows(t); n != 0 {
			t.Errorf("device_store holds %d rows after a cancelled pairing", n)
		}
	})
}

func testPairOtherMethods(t *testing.T, w *world) {
	for _, v := range w.p.OtherPairMethods {
		t.Run(v.Method.String(), func(t *testing.T) {
			t.Parallel()
			a := w.account(t, accountOptions{})
			sc := w.p.Script(Plan{Steps: []Step{{Messages: 1}}})
			r := a.start(t, sc, startOptions{})
			a.addSensitive(slices.Collect(maps.Values(v.Cookies))...)
			res := r.pairWith(&runnerv1.PairRequest{Method: v.Method, ExpectedNumber: a.Number, GoogleCookies: v.Cookies})
			if res.err != nil || !res.succeeded() {
				t.Fatalf("pair with %v: %s", v.Method, res)
			}
			if len(res.secrets) == 0 || res.secrets[0] == "" {
				t.Fatalf("the pair stream carried no secret before succeeding: %s", res)
			}
			if v.SecretPattern != nil && !v.SecretPattern.MatchString(res.secrets[0]) {
				t.Errorf("pairing secret %q does not match the method's format %s", res.secrets[0], v.SecretPattern)
			}
			if got := res.final.GetSucceeded().GetIdentity(); got != w.p.Identity {
				t.Errorf("PairingSucceeded.identity = %q, want %q", got, w.p.Identity)
			}
			r.waitConnected(connectTimeout)
			var evs []event
			eventually(t, waitDefault, "pairing and connected events in order", func() (bool, string) {
				evs = a.events(t)
				i := 0
				if v.SecretEvent != "" {
					i = indexOf(evs, 0, func(e event) bool { return e.DetailType == v.SecretEvent })
				}
				j := indexOf(evs, max(i, 0), func(e event) bool { return e.DetailType == "pairing.succeeded" })
				k := indexOf(evs, max(j, 0), isState("connected", ""))
				return i >= 0 && j >= i && k > j, describeEvents(evs)
			})
			checkEnvelopeFields(t, a, evs)
			for _, s := range res.secrets {
				for _, e := range w.aws.Entries() {
					if strings.Contains(e.Detail, s) {
						t.Errorf("the pairing secret appears in event %s", e.Detail)
					}
				}
				if w.bodies.contains(s) {
					t.Errorf("the pairing secret appears in a recorded AWS request")
				}
			}
			a.waitRows(t, waitDefault, len(sc.Inbox))
			checkDeviceStore(t, a)
		})
	}
}

func testQRRefresh(t *testing.T, w *world) {
	const refreshes = 2
	a := w.account(t, accountOptions{})
	r := a.start(t, w.p.Script(Plan{Pair: PairPlan{Delay: 3 * time.Second, Refreshes: refreshes}}), startOptions{})
	res := r.pairWith(r.pairRequest(runnerv1.PairMethod_PAIR_METHOD_QR, a.Number))
	if res.err != nil || !res.succeeded() {
		t.Fatalf("pair by QR: %s", res)
	}
	distinct := map[string]bool{}
	for i, k := range res.kinds {
		if k != "qr" {
			t.Fatalf("a QR pairing stream carried a %s part: %s", k, res)
		}
		distinct[res.secrets[i]] = true
	}
	if len(distinct) != refreshes+1 {
		t.Errorf("the stream carried %d distinct QR payloads, want the first and %d refreshes: %s", len(distinct), refreshes, res)
	}
	eventually(t, waitDefault, "one pairing.qr event per payload", func() (bool, string) {
		evs := a.events(t)
		n := 0
		for _, e := range evs {
			if e.DetailType == "pairing.qr" {
				n++
			}
		}
		return n == refreshes+1, describeEvents(evs)
	})
	r.waitConnected(connectTimeout)
}

func testLogout(t *testing.T, w *world) {
	a, r, _ := w.paired(t, Plan{Steps: []Step{{Messages: 1}}}, startOptions{})
	ctx, cancel := r.ctx()
	defer cancel()
	asked := time.Now()
	resp, err := r.Client.Logout(ctx, &runnerv1.LogoutRequest{})
	if err != nil {
		t.Fatalf("Logout: %v", err)
	}
	if s := resp.GetStatus(); s.GetState() != runnerv1.EngineState_ENGINE_STATE_UNPAIRED || s.GetReason() != runnerv1.DisconnectReason_DISCONNECT_REASON_UNSPECIFIED || s.GetPaired() {
		t.Errorf("Logout status %s, want unpaired without a reason and not paired", describeStatus(s))
	}
	a.waitEmptyStore(t)
	r.waitState(waitDefault, runnerv1.EngineState_ENGINE_STATE_UNPAIRED, runnerv1.DisconnectReason_DISCONNECT_REASON_UNSPECIFIED)
	var reported []string
	eventually(t, waitDefault, "an engine.state event for the logout", func() (bool, string) {
		reported = states(a.eventsSince(t, asked))
		return len(reported) > 0, "none"
	})
	if !slices.Equal(reported, []string{"unpaired"}) {
		t.Errorf("the logout was reported as %v, want one unpaired", reported)
	}
	r.pair()
	r.waitConnected(connectTimeout)
	checkDeviceStore(t, a)
}
