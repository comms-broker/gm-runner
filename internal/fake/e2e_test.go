package fake_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/engine/enginetest"
	"github.com/comms-broker/gm-runner/internal/fake"
)

type rig struct {
	t      *testing.T
	client *fake.Client
	e      *engine.Engine
	clock  *enginetest.Clock
	notes  *enginetest.Recorder
	sink   *collector
}

func newRig(t *testing.T, s *fake.Script) *rig {
	t.Helper()
	client, err := fake.New(fast(s), fake.Options{Owner: owner})
	if err != nil {
		t.Fatal(err)
	}
	r := &rig{t: t, client: client, clock: enginetest.NewClock(), notes: &enginetest.Recorder{}, sink: &collector{}}
	r.e, err = engine.New(engine.Options{Client: client, Owner: owner, Notifier: r.notes, Sink: r.sink.handle, Clock: r.clock, Jitter: enginetest.MaxJitter})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		r.e.Stop()
		client.Disconnect()
	})
	if err := r.e.Start(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	return r
}

func (r *rig) wait(state engine.State, reason engine.Reason, paired bool) {
	r.t.Helper()
	enginetest.WaitStatus(r.t, r.e, engine.Status{State: state, Reason: reason, Paired: paired})
}

func (r *rig) waitData(n int) []engine.Event {
	r.t.Helper()
	return r.sink.waitData(r.t, n)
}

func TestEndToEndPairByQR(t *testing.T) {
	s := fake.DefaultScript()
	s.QRRefreshes = 2
	r := newRig(t, s)
	r.wait(engine.StateUnpaired, "", false)
	qr, err := r.e.PairQR(context.Background())
	if err != nil || qr == "" {
		t.Fatalf("PairQR = %q, %v", qr, err)
	}
	r.notes.WaitFor(t, enginetest.Note{Kind: "paired", Identity: owner})
	r.wait(engine.StateConnected, "", true)
	if r.notes.Count("qr") != 3 {
		t.Fatalf("QR payloads = %d, want the first and 2 refreshes", r.notes.Count("qr"))
	}
	for _, n := range r.notes.Find("qr") {
		if n.ExpiresAt.IsZero() {
			t.Fatalf("a QR payload was issued without an expiry: %+v", n)
		}
	}
	events := r.waitData(defaultEvents)
	if _, ok := events[0].(engine.Conversation); !ok {
		t.Fatalf("first event = %T", events[0])
	}
	if r.notes.Count("session") == 0 {
		t.Fatal("no session change was reported after pairing")
	}
	sess, err := r.client.Session()
	if err != nil || sess == nil {
		t.Fatalf("Session = %v", err)
	}
	media := events[7].(engine.Message).Attachments[0].Media
	rc, err := r.e.FetchMedia(context.Background(), media, engine.MediaLimits{MaxBytes: 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	if data, err := io.ReadAll(rc); err != nil || len(data) != int(media.Size()) {
		t.Fatalf("FetchMedia read %d bytes, %v", len(data), err)
	}
}

func TestEndToEndPairByEmoji(t *testing.T) {
	r := newRig(t, fake.DefaultScript())
	emoji, err := r.e.PairGoogle(context.Background(), map[string]string{"SID": "synthetic", "OSID": "synthetic"})
	if err != nil || emoji == "" {
		t.Fatalf("PairGoogle = %q, %v", emoji, err)
	}
	enginetest.Eventually(t, func() bool { return r.notes.Count("emoji") == 1 }, "the emoji notification")
	if n := r.notes.Find("emoji")[0]; n.Payload != emoji || !n.ExpiresAt.Equal(r.clock.Now().Add(engine.PairTimeout)) {
		t.Fatalf("emoji notification = %+v", n)
	}
	r.notes.WaitFor(t, enginetest.Note{Kind: "paired", Identity: owner})
	r.wait(engine.StateConnected, "", true)
	r.waitData(defaultEvents)
}

func TestEndToEndOwnerMismatch(t *testing.T) {
	s := fake.DefaultScript()
	s.Account = "+15550100099"
	r := newRig(t, s)
	if _, err := r.e.PairQR(context.Background()); err != nil {
		t.Fatal(err)
	}
	r.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectOwnerMismatch})
	r.wait(engine.StateUnpaired, "", false)
	if len(r.sink.data()) != 0 {
		t.Fatalf("%d events reached the sink for a foreign phone", len(r.sink.data()))
	}
	if r.client.Paired() {
		t.Fatal("the foreign session was not wiped")
	}
	if r.notes.Count("paired") != 0 {
		t.Fatal("a foreign phone was reported as paired")
	}
}

func TestEndToEndStoredForeignSession(t *testing.T) {
	s := fake.DefaultScript()
	s.Account, s.Paired = "+15550100099", true
	r := newRig(t, s)
	r.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectOwnerMismatch})
	r.wait(engine.StateUnpaired, "", false)
}

func TestEndToEndNumbersUnknown(t *testing.T) {
	s := fake.DefaultScript()
	s.NumbersUnknown = true
	r := newRig(t, s)
	if _, err := r.e.PairQR(context.Background()); err != nil {
		t.Fatal(err)
	}
	r.clock.WaitTimer(t, engine.OwnerCheckWindow)
	r.wait(engine.StateConnecting, "", true)
	time.Sleep(30 * time.Millisecond)
	if len(r.sink.data()) != 0 {
		t.Fatal("data was handed on before the owner was known")
	}
	r.clock.Advance(engine.OwnerCheckWindow)
	r.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectOwnerMismatch})
	r.wait(engine.StateUnpaired, "", false)
}

func TestEndToEndReconnectWithBackoff(t *testing.T) {
	s := fake.DefaultScript()
	s.Paired, s.ConnectFailures = true, 2
	r := newRig(t, s)
	r.clock.WaitTimer(t, 2*time.Second)
	r.clock.Advance(2 * time.Second)
	r.clock.WaitTimer(t, 4*time.Second)
	r.clock.Advance(4*time.Second - time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	r.wait(engine.StateConnecting, "", true)
	r.clock.Advance(time.Millisecond)
	r.wait(engine.StateConnected, "", true)
	r.waitData(defaultEvents)
}

func TestEndToEndDisconnectStepResumes(t *testing.T) {
	src := `{"paired": true, "steps": [` + conv1 + `, {"disconnect": {}}, {"message": {"chat": "1", "id": "a", "from": "+15550100021", "text": "after the drop"}}]}`
	r := newRig(t, mustScript(t, src))
	r.waitData(1)
	r.wait(engine.StateConnecting, "", true)
	r.clock.WaitTimer(t, 2*time.Second)
	r.clock.Advance(2 * time.Second)
	r.wait(engine.StateConnected, "", true)
	events := r.waitData(2)
	if m := events[1].(engine.Message); m.ID != "a" {
		t.Fatalf("resumed with %+v", m)
	}
}

func TestEndToEndStops(t *testing.T) {
	for _, tt := range []struct {
		stop   string
		reason engine.Reason
		paired bool
	}{
		{fake.StopReplaced, engine.ReasonReplaced, true},
		{fake.StopConnectFailure, engine.ReasonConnectFailure, true},
		{fake.StopOutdated, engine.ReasonOutdated, true},
		{fake.StopLoggedOut, engine.ReasonLoggedOut, false},
	} {
		t.Run(tt.stop, func(t *testing.T) {
			src := `{"paired": true, "newer_version": true, "steps": [` + conv1 + `, {"stop": "` + tt.stop + `"}, {"message": {"chat": "1", "id": "a", "from": "+15550100021", "text": "after"}}]}`
			r := newRig(t, mustScript(t, src))
			r.wait(engine.StateDisconnected, tt.reason, tt.paired)
			r.clock.Advance(time.Hour)
			time.Sleep(20 * time.Millisecond)
			r.wait(engine.StateDisconnected, tt.reason, tt.paired)
			if !tt.paired {
				if err := r.e.Reconnect(); !errors.Is(err, engine.ErrNotPaired) {
					t.Fatalf("Reconnect after logout = %v", err)
				}
				if _, err := r.e.PairQR(context.Background()); err != nil {
					t.Fatalf("PairQR after logout = %v", err)
				}
				r.notes.WaitFor(t, enginetest.Note{Kind: "paired", Identity: owner})
				r.wait(engine.StateConnected, "", true)
				return
			}
			if err := r.e.Reconnect(); err != nil {
				t.Fatal(err)
			}
			r.wait(engine.StateConnected, "", true)
			events := r.waitData(2)
			if m, ok := events[1].(engine.Message); !ok || m.ID != "a" {
				t.Fatalf("after the explicit reconnect: %+v", events)
			}
		})
	}
}

func TestEndToEndOutdatedWithoutANewerVersionStaysOutdated(t *testing.T) {
	src := `{"paired": true, "steps": [` + conv1 + `, {"stop": "outdated"}, {"message": {"chat": "1", "id": "a", "from": "+15550100021", "text": "after"}}]}`
	r := newRig(t, mustScript(t, src))
	r.wait(engine.StateDisconnected, engine.ReasonOutdated, true)
	if err := r.e.Reconnect(); err != nil {
		t.Fatal(err)
	}
	r.wait(engine.StateDisconnected, engine.ReasonOutdated, true)
	time.Sleep(20 * time.Millisecond)
	if got := r.sink.data(); len(got) != 1 {
		t.Fatalf("an outdated client connected and played %+v", got)
	}
}

func TestEndToEndPhoneUnreachableAndBack(t *testing.T) {
	src := `{"paired": true, "steps": [` + conv1 + `, {"phone": "unreachable"}, {"wait_ms": 150}, {"phone": "reachable"}]}`
	r := newRig(t, mustScript(t, src))
	r.wait(engine.StateDisconnected, engine.ReasonPhoneUnreachable, true)
	r.wait(engine.StateConnected, "", true)
}

func TestEndToEndSendOutcomes(t *testing.T) {
	chat, _ := engine.NewChatID("1")
	for _, tt := range []struct {
		send string
		want error
	}{
		{send: `{"outcome": "sent"}`},
		{send: `{"outcome": "rejected", "code": "failure_2"}`, want: engine.ErrRejected},
		{send: `{"outcome": "unknown"}`, want: engine.ErrOutcomeUnknown},
		{send: `{"outcome": "recipient_unavailable"}`, want: engine.ErrRecipientUnavailable},
		{send: `{"outcome": "not_connected"}`, want: engine.ErrNotConnected},
	} {
		t.Run(tt.send, func(t *testing.T) {
			r := newRig(t, mustScript(t, `{"paired": true, "send": `+tt.send+`, "steps": [`+conv1+`]}`))
			r.wait(engine.StateConnected, "", true)
			id := engine.WireID("snd_0123456789abcdef")
			sent, err := r.e.Send(context.Background(), engine.SendRequest{ID: id, Chat: chat, Text: "hello"})
			if tt.want != nil {
				if !errors.Is(err, tt.want) {
					t.Fatalf("Send = %v, want %v", err, tt.want)
				}
				return
			}
			if err != nil || sent.ID != id {
				t.Fatalf("Send = %+v, %v", sent, err)
			}
			r.sink.waitFor(t, func(ev engine.Event) bool { m, ok := ev.(engine.Message); return ok && m.SendID == id && m.FromMe })
		})
	}
}

func TestEndToEndPairingTimesOut(t *testing.T) {
	s := fake.DefaultScript()
	s.Pair = &fake.PairScript{Outcome: fake.PairTimeout}
	r := newRig(t, s)
	if _, err := r.e.PairQR(context.Background()); err != nil {
		t.Fatal(err)
	}
	r.notes.WaitFor(t, enginetest.Note{Kind: "rejected", Reason: engine.RejectTimeout})
	r.wait(engine.StateUnpaired, "", false)
	if _, err := r.e.PairQR(context.Background()); err != nil {
		t.Fatalf("PairQR after a timeout = %v", err)
	}
}

func TestEndToEndSessionSurvivesARestart(t *testing.T) {
	r := newRig(t, fake.DefaultScript())
	if _, err := r.e.PairQR(context.Background()); err != nil {
		t.Fatal(err)
	}
	r.wait(engine.StateConnected, "", true)
	r.waitData(3)
	r.e.Stop()
	r.client.Disconnect()
	taken := r.sink.data()
	sess, err := r.client.Session()
	if err != nil || sess == nil {
		t.Fatalf("Session = %q, %v", sess, err)
	}
	client, err := fake.New(fast(fake.DefaultScript()), fake.Options{Owner: owner, Session: sess})
	if err != nil {
		t.Fatal(err)
	}
	notes := &enginetest.Recorder{}
	sink := &collector{}
	e, err := engine.New(engine.Options{Client: client, Owner: owner, Notifier: notes, Sink: sink.handle, Clock: enginetest.NewClock()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		e.Stop()
		client.Disconnect()
	})
	if err := e.Start(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	enginetest.WaitStatus(t, e, engine.Status{State: engine.StateConnected, Paired: true})
	if st := e.Status(); st.Identity != owner {
		t.Fatalf("status after the restart = %+v", st)
	}
	resumed := sink.waitData(t, defaultEvents-len(taken))
	time.Sleep(50 * time.Millisecond)
	if got := sink.data(); len(got) != defaultEvents-len(taken) {
		t.Fatalf("after %d events taken before the restart, %d were played after it, want %d", len(taken), len(got), defaultEvents-len(taken))
	}
	if fmt.Sprintf("%+v", resumed[0]) == fmt.Sprintf("%+v", taken[len(taken)-1]) {
		t.Fatalf("the last event taken before the restart was played again: %+v", resumed[0])
	}
}

func TestEndToEndOtherStepsRestartTheScript(t *testing.T) {
	src := `{"paired": true, "steps": [` + conv1 + `, {"message": {"chat": "1", "id": "a", "from": "+15550100021", "text": "first"}}]}`
	r := newRig(t, mustScript(t, src))
	r.waitData(2)
	r.e.Stop()
	r.client.Disconnect()
	sess, err := r.client.Session()
	if err != nil {
		t.Fatal(err)
	}
	other := `{"steps": [` + conv1 + `, {"message": {"chat": "1", "id": "b", "from": "+15550100021", "text": "second"}}]}`
	client, err := fake.New(fast(mustScript(t, other)), fake.Options{Owner: owner, Session: sess})
	if err != nil {
		t.Fatal(err)
	}
	sink := &collector{}
	e, err := engine.New(engine.Options{Client: client, Owner: owner, Sink: sink.handle, Clock: enginetest.NewClock()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		e.Stop()
		client.Disconnect()
	})
	if err := e.Start(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	if events := sink.waitData(t, 2); events[1].(engine.Message).ID != "b" {
		t.Fatalf("a script with other steps did not start from its first step: %+v", events)
	}
}

func TestEndToEndEchoOfASendCarriesTheWireID(t *testing.T) {
	src := `{"paired": true, "steps": [` + conv1 + `, {"message": {"chat": "1", "id": "echo-1", "from_me": true, "send_id": "snd_8f3a2c9d4e5b6a70", "text": "sent before the restart"}}]}`
	r := newRig(t, mustScript(t, src))
	events := r.waitData(2)
	m, ok := events[1].(engine.Message)
	if !ok || m.SendID != "tmp_107566446008" || !m.FromMe || m.ID != "echo-1" {
		t.Fatalf("echo = %+v", events[1])
	}
}

func TestEndToEndDefaultScriptAnswersAPingWithAPong(t *testing.T) {
	r := newRig(t, fake.DefaultScript())
	if _, err := r.e.PairQR(context.Background()); err != nil {
		t.Fatal(err)
	}
	r.wait(engine.StateConnected, "", true)
	r.waitData(defaultEvents)
	chat, _ := engine.NewChatID("1001")
	alice, _ := engine.ParticipantFromPhone("+15550100021")
	id := engine.WireID("snd_0123456789abcdef")
	if _, err := r.e.Send(context.Background(), engine.SendRequest{ID: id, Chat: chat, Text: "ping from the gateway"}); err != nil {
		t.Fatal(err)
	}
	pong := r.sink.waitFor(t, func(ev engine.Event) bool {
		m, ok := ev.(engine.Message)
		return ok && !m.FromMe && m.Chat == chat && m.Text == "pong: ping from the gateway"
	}).(engine.Message)
	if pong.Sender != alice || pong.Protocol != engine.ProtocolRCS {
		t.Fatalf("pong = %+v", pong)
	}
	if got := r.sink.data(); len(got) != defaultEvents+2 {
		t.Fatalf("%d data events after the default script, the echo and the pong, want %d", len(got), defaultEvents+2)
	}
}
