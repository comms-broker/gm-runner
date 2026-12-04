package app

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/links"
)

const (
	alice = "+15550100021"
	carol = "+15550100023"
)

func conversation(id string, group bool, rcs bool, members ...string) map[string]any {
	var ps []any
	for _, m := range members {
		ps = append(ps, map[string]any{"address": m, "name": "Name " + m[len(m)-2:]})
	}
	return map[string]any{"conversation": map[string]any{"id": id, "name": "Chat " + id, "group": group, "rcs": rcs, "participants": ps}}
}

func message(chat, id, from, text string) map[string]any {
	m := map[string]any{"chat": chat, "id": id, "text": text}
	if from == "" {
		m["from_me"] = true
	} else {
		m["from"] = from
	}
	return map[string]any{"message": m}
}

func pairedScript(steps ...any) map[string]any {
	if steps == nil {
		steps = []any{}
	}
	return map[string]any{"paired": true, "steps": steps}
}

func TestScriptedEventsBecomeSealedInboxRowsInOrder(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.script(pairedScript(
		conversation("1001", false, true, alice),
		conversation("1003", true, true, alice, carol),
		message("1001", "m-1", alice, "hello there"),
		message("1001", "m-2", "", "see you"),
		map[string]any{"message": map[string]any{"chat": "1003", "id": "m-3", "from": carol, "text": "the map", "attachment": map[string]any{"mime_type": "image/png", "name": "map.png", "data_base64": "iVBORw0KGgo="}}},
		map[string]any{"edit": map[string]any{"chat": "1001", "id": "m-2", "text": "see you at ten"}},
		map[string]any{"revoke": map[string]any{"chat": "1001", "id": "m-1"}},
		conversation("1004", false, false, alice),
		message("1004", "m-4", alice, "sent as SMS"),
	))
	in := e.start()
	in.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	eventually(t, "the scripted rows", func() bool { return len(e.inbox()) >= 9 })
	time.Sleep(200 * time.Millisecond)
	envs := e.inbox()
	got := keysOf(envs)
	contact := key{"contact", "gm:" + alice}
	want := []key{
		contact,
		{"group", chat("1003")},
		{"message", "m-1"},
		{"message", "m-2"},
		{"message", "m-3"},
		{"edit", "m-2"},
		{"revoke", "m-1"},
		{"link", chat("1001") + ">" + chat("1004")},
		contact,
		{"message", "m-4"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("inbox rows\n got %v\nwant %v", got, want)
	}
	link := envs[7].GetIdentity()
	if link.GetSource() != links.Source {
		t.Fatalf("identity link %v", link)
	}
	edit := envs[5].GetMessage()
	if edit.GetKind() != runnerv1.MessageKind_MESSAGE_KIND_EDIT || edit.GetText() != "see you at ten" || edit.GetChat() != chat("1001") {
		t.Fatalf("edit envelope %v", edit)
	}
	revoke := envs[6].GetMessage()
	if revoke.GetKind() != runnerv1.MessageKind_MESSAGE_KIND_REVOKE || revoke.GetTarget().GetId() != "m-1" {
		t.Fatalf("revoke envelope %v", revoke)
	}
	media := envs[4].GetMessage()
	if media.GetKind() != runnerv1.MessageKind_MESSAGE_KIND_MEDIA || media.GetMedia() == nil {
		t.Fatalf("media envelope %v", media)
	}
	for _, env := range envs {
		if env.GetV() != 1 {
			t.Fatalf("envelope version %d", env.GetV())
		}
	}
	if e.count("SELECT count(*) FROM inbox WHERE account_id = $1 AND position('hello there'::bytea in payload) > 0", e.acct.AccountID) != 0 {
		t.Fatal("an inbox payload is not sealed")
	}
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
	logs := in.logs()
	for _, raw := range []string{"m-1", "m-2", "m-4", chat("1001"), chat("1004"), "hello there", "see you"} {
		if strings.Contains(logs, `"`+raw+`"`) || strings.Contains(logs, raw+`"`) {
			t.Errorf("the logs carry %q", raw)
		}
	}

	e.script(pairedScript(conversation("1004", false, false, alice), message("1004", "m-5", alice, "after the restart")))
	again := e.start()
	again.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	eventually(t, "the rows after the restart", func() bool { return len(e.inbox()) >= len(envs)+2 })
	time.Sleep(200 * time.Millisecond)
	after := keysOf(e.inbox())[len(envs):]
	if !slices.Equal(after, []key{contact, {"message", "m-5"}}) {
		t.Fatalf("rows after the restart %v", after)
	}
	if err := again.stop(); err != nil {
		t.Fatal(err)
	}
}

func TestSendReturnsTheWireIDAndTheEchoIsWrittenUnderIt(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	script := pairedScript(conversation("1001", false, true, alice))
	script["send"] = map[string]any{"outcome": "sent", "delay_ms": 500}
	e.script(script)
	in := e.start()
	in.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	eventually(t, "the conversation row", func() bool { return len(e.inbox()) >= 1 })
	const sendID = "snd_0123456789abcdef"
	var (
		wg      sync.WaitGroup
		answers [2]*runnerv1.SendResponse
		errs    [2]error
	)
	for i, id := range []string{sendID, "snd_fedcba9876543210"} {
		wg.Go(func() {
			if i == 1 {
				time.Sleep(100 * time.Millisecond)
			}
			answers[i], errs[i] = in.client.Send(in.ctx(), &runnerv1.SendRequest{SendId: id, Chat: chat("1001"), Text: "message " + id})
		})
	}
	wg.Wait()
	if errs[0] != nil || errs[1] != nil {
		t.Fatalf("Send errors %v %v", errs[0], errs[1])
	}
	if answers[0].GetOutcome() != runnerv1.SendOutcome_SEND_OUTCOME_SENT || answers[0].GetMessageId() != engine.WireID(sendID) {
		t.Fatalf("first Send %v, want message id %s", answers[0], engine.WireID(sendID))
	}
	if answers[1].GetOutcome() != runnerv1.SendOutcome_SEND_OUTCOME_BUSY {
		t.Fatalf("concurrent Send %v", answers[1])
	}
	eventually(t, "the echo row", func() bool {
		return slices.Contains(keysOf(e.inbox()), key{"message", engine.WireID(sendID)})
	})
	for _, env := range e.inbox() {
		if m := env.GetMessage(); m != nil && m.GetId() == engine.WireID(sendID) && (!m.GetFromMe() || m.GetText() != "message "+sendID) {
			t.Fatalf("echo row %v", m)
		}
	}
	hist, err := in.client.RequestHistory(in.ctx(), &runnerv1.RequestHistoryRequest{Chat: chat("1001"), Count: 10})
	if err != nil || hist.GetStatus() != runnerv1.HistoryRequestStatus_HISTORY_REQUEST_STATUS_UNSUPPORTED {
		t.Fatalf("RequestHistory = %v, %v", hist, err)
	}
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
}

func TestPhoneUnreachableAndBack(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.script(pairedScript(
		conversation("1001", false, true, alice),
		map[string]any{"phone": "unreachable"},
		map[string]any{"wait_ms": 1500},
		map[string]any{"phone": "reachable"},
		message("1001", "m-1", alice, "back again"),
	))
	in := e.start()
	in.waitState(runnerv1.EngineState_ENGINE_STATE_DISCONNECTED, runnerv1.DisconnectReason_DISCONNECT_REASON_PHONE_UNREACHABLE)
	in.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	eventually(t, "the message after the phone came back", func() bool {
		return slices.Contains(keysOf(e.inbox()), key{"message", "m-1"})
	})
	eventually(t, "both state events on the bus", func() bool {
		var reasons []string
		for _, en := range e.busEntries("engine.state") {
			reasons = append(reasons, en.Detail)
		}
		joined := strings.Join(reasons, "\n")
		return strings.Contains(joined, "phone_unreachable") && strings.LastIndex(joined, `"connected"`) > strings.Index(joined, "phone_unreachable")
	})
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
}

func TestSendBudgetRefusesOverTheLimitAndSurvivesARestart(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.vars["CB_SEND_BUDGET_PER_MINUTE"] = "1"
	e.script(pairedScript(conversation("1001", false, true, alice)))
	in := e.start()
	in.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	send := func(in *instance, n int) (*runnerv1.SendResponse, error) {
		return in.client.Send(in.ctx(), &runnerv1.SendRequest{SendId: fmt.Sprintf("snd_%016x", n), Chat: chat("1001"), Text: "budgeted"})
	}
	if r, err := send(in, 1); err != nil || r.GetOutcome() != runnerv1.SendOutcome_SEND_OUTCOME_SENT {
		t.Fatalf("first send %v %v", r, err)
	}
	if _, err := send(in, 2); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("send over the budget = %v", err)
	}
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
	again := e.start()
	again.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	if _, err := send(again, 3); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("send over the budget after a restart = %v", err)
	}
	if err := again.stop(); err != nil {
		t.Fatal(err)
	}
}

func TestPairedRunnerRestartsConnectedWithoutPairing(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.script(map[string]any{"pair": map[string]any{"outcome": "success", "delay_ms": 100}, "steps": []any{conversation("1001", false, true, alice)}})
	in := e.start()
	if got := in.pairQR(); got[len(got)-1].GetSucceeded() == nil {
		t.Fatalf("pairing %v", got)
	}
	in.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
	if e.count("SELECT count(*) FROM device_store WHERE account_id = $1", e.acct.AccountID) == 0 {
		t.Fatal("no session was stored")
	}
	again := e.start()
	st := again.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	if !st.GetPaired() || st.GetIdentity() == "" {
		t.Fatalf("restarted state %v", st)
	}
	if got := again.pairQR(); got[0].GetRejected().GetReason() != runnerv1.PairRejection_PAIR_REJECTION_ALREADY_PAIRED {
		t.Fatalf("Pair after the restart %v", got)
	}
	if err := again.stop(); err != nil {
		t.Fatal(err)
	}
}

func TestRestartBudgetOnTheSeventhStart(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.vars["CB_RESTART_BUDGET"] = "1"
	e.script(pairedScript())
	for start := 1; start <= 7; start++ {
		in := e.start()
		st := in.state()
		budget := st.GetState() == runnerv1.EngineState_ENGINE_STATE_DISCONNECTED && st.GetReason() == runnerv1.DisconnectReason_DISCONNECT_REASON_RESTART_BUDGET
		if budget != (start == 7) {
			t.Fatalf("start %d: state %v", start, st)
		}
		if err := in.stop(); err != nil {
			t.Fatal(err)
		}
	}
	e.vars["CB_RESTART_BUDGET"] = "0"
	in := e.start()
	in.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
}

func TestUnpairedRunnerKeepsItsStartsAcrossDrains(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.vars["CB_RESTART_BUDGET"] = "1"
	e.script(map[string]any{"steps": []any{}})
	for start := 1; start <= 7; start++ {
		in := e.start()
		st := in.state()
		budget := st.GetState() == runnerv1.EngineState_ENGINE_STATE_DISCONNECTED && st.GetReason() == runnerv1.DisconnectReason_DISCONNECT_REASON_RESTART_BUDGET
		if budget != (start == 7) {
			t.Fatalf("start %d: state %v", start, st)
		}
		if err := in.stop(); err != nil {
			t.Fatal(err)
		}
		if e.deviceRows() != 1 || in.logLines("device_store_wiped") != 0 {
			t.Fatalf("start %d: %d device rows after the drain\n%s", start, e.deviceRows(), in.logs())
		}
	}
}

func TestLogoutEmptiesTheDeviceStore(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.script(pairedScript(conversation("1001", false, true, alice), conversation("1004", false, false, alice)))
	in := e.start()
	in.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	eventually(t, "the direct-chat row", func() bool { return e.deviceRows() >= 1 })
	resp, err := in.client.Logout(in.ctx(), &runnerv1.LogoutRequest{})
	if err != nil {
		t.Fatalf("Logout = %v", err)
	}
	if st := resp.GetStatus(); st.GetPaired() || st.GetState() != runnerv1.EngineState_ENGINE_STATE_UNPAIRED || st.GetReason() != runnerv1.DisconnectReason_DISCONNECT_REASON_UNSPECIFIED {
		t.Fatalf("Logout status %v", resp.GetStatus())
	}
	eventually(t, "the device store to be emptied", func() bool { return e.deviceRows() == 0 })
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
	if e.deviceRows() != 0 {
		t.Fatal("the drain wrote the device store after a logout")
	}
}

func TestUnpairingByThePhoneEmptiesTheDeviceStore(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.script(map[string]any{"pair": map[string]any{"outcome": "success", "delay_ms": 100}, "steps": []any{
		conversation("1001", false, true, alice),
		map[string]any{"wait_ms": 800},
		map[string]any{"stop": "logged_out"},
	}})
	in := e.start()
	if got := in.pairQR(); got[len(got)-1].GetSucceeded() == nil {
		t.Fatalf("pairing %v", got)
	}
	eventually(t, "the session and direct-chat rows", func() bool { return e.deviceRows() >= 2 })
	in.waitState(runnerv1.EngineState_ENGINE_STATE_DISCONNECTED, runnerv1.DisconnectReason_DISCONNECT_REASON_LOGGED_OUT)
	eventually(t, "the device store to be emptied", func() bool { return e.deviceRows() == 0 })
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
	if e.deviceRows() != 0 {
		t.Fatal("the drain wrote the device store after the phone unpaired")
	}
}
