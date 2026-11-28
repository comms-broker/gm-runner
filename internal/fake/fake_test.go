package fake_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sync"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/engine/enginetest"
	"github.com/comms-broker/gm-runner/internal/fake"
)

const owner = "+15550100010"

const defaultEvents = 18

func mustScript(t *testing.T, src string) *fake.Script {
	t.Helper()
	s, err := fake.ParseScript([]byte(src))
	if err != nil {
		t.Fatalf("ParseScript: %v", err)
	}
	return s
}

func fast(s *fake.Script) *fake.Script {
	one := 1
	s.IntervalMS = &one
	if s.Pair == nil {
		s.Pair = &fake.PairScript{Outcome: fake.PairSuccess}
	}
	if s.Pair.DelayMS == nil {
		five := 5
		s.Pair.DelayMS = &five
	}
	return s
}

type collector struct {
	mu     sync.Mutex
	events []engine.Event
	refuse func(engine.Event) bool
}

func (c *collector) handle(ev engine.Event) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.refuse != nil && c.refuse(ev) {
		return false
	}
	c.events = append(c.events, ev)
	return true
}

func (c *collector) all() []engine.Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]engine.Event(nil), c.events...)
}

func (c *collector) data() []engine.Event {
	var out []engine.Event
	for _, ev := range c.all() {
		if engine.IsData(ev) {
			out = append(out, ev)
		}
	}
	return out
}

func (c *collector) waitData(t *testing.T, n int) []engine.Event {
	t.Helper()
	enginetest.Eventually(t, func() bool { return len(c.data()) >= n }, "%d data events", n)
	return c.data()
}

func (c *collector) waitFor(t *testing.T, match func(engine.Event) bool) engine.Event {
	t.Helper()
	var found engine.Event
	enginetest.Eventually(t, func() bool {
		for _, ev := range c.all() {
			if match(ev) {
				found = ev
				return true
			}
		}
		return false
	}, "a matching event")
	return found
}

func newFake(t *testing.T, s *fake.Script, o fake.Options) (*fake.Client, *collector) {
	t.Helper()
	if o.Owner == "" {
		o.Owner = owner
	}
	c, err := fake.New(s, o)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	col := &collector{}
	c.OnEvent(col.handle)
	t.Cleanup(c.Disconnect)
	return c, col
}

func TestNewOptions(t *testing.T) {
	if _, err := fake.New(mustScript(t, `{"steps": []}`), fake.Options{Owner: "nope"}); !errors.Is(err, engine.ErrInvalidOwner) {
		t.Fatalf("New without an account or owner = %v", err)
	}
	if _, err := fake.New(mustScript(t, `{"account": "+15550100099", "steps": []}`), fake.Options{}); err != nil {
		t.Fatalf("New with an account = %v", err)
	}
	if _, err := fake.New(nil, fake.Options{Owner: owner, Session: []byte(`{"v":2}`)}); !errors.Is(err, fake.ErrBadSession) {
		t.Fatalf("New with a foreign session = %v", err)
	}
	c, err := fake.New(nil, fake.Options{Owner: owner})
	if err != nil || c.Paired() {
		t.Fatalf("New with the default script = %v, paired %v", err, c.Paired())
	}
}

func TestSessionRoundTrip(t *testing.T) {
	c, _ := newFake(t, mustScript(t, `{"paired": true, "steps": []}`), fake.Options{})
	if !c.Paired() || len(c.Numbers()) != 1 || c.Numbers()[0] != owner {
		t.Fatalf("paired script: paired %v numbers %v", c.Paired(), c.Numbers())
	}
	sess, err := c.Session()
	if err != nil || len(sess) == 0 {
		t.Fatalf("Session = %q, %v", sess, err)
	}
	restored, col := newFake(t, fast(mustScript(t, `{"account": "+15550100099", "steps": []}`)), fake.Options{Session: sess})
	if !restored.Paired() || restored.Numbers()[0] != owner {
		t.Fatal("restoring the session lost state")
	}
	if err := restored.Connect(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	col.waitFor(t, func(ev engine.Event) bool {
		s, ok := ev.(engine.SelfNumbers)
		return ok && len(s.Numbers) == 1 && s.Numbers[0] == owner
	})
	for _, bad := range []string{`{"v":1,"fake":true}`, `{"v":1,"fake":true,"account":"5550100010"}`} {
		if _, err := fake.New(nil, fake.Options{Owner: owner, Session: []byte(bad)}); !errors.Is(err, fake.ErrBadSession) {
			t.Fatalf("New with session %s = %v", bad, err)
		}
	}
	c.Wipe()
	if sess, err := c.Session(); sess != nil || err != nil || c.Paired() {
		t.Fatalf("Session after Wipe = %q, %v", sess, err)
	}
	unknown, _ := newFake(t, mustScript(t, `{"paired": true, "numbers_unknown": true, "steps": []}`), fake.Options{})
	if len(unknown.Numbers()) != 0 {
		t.Fatal("numbers_unknown revealed a number")
	}
}

func TestConnectFailures(t *testing.T) {
	c, col := newFake(t, fast(mustScript(t, `{"paired": true, "connect_failures": 2, "steps": []}`)), fake.Options{})
	for i := range 2 {
		if err := c.Connect(context.Background(), uint64(i+1)); !errors.Is(err, fake.ErrConnectFailure) {
			t.Fatalf("connect %d = %v", i+1, err)
		}
	}
	if err := c.Connect(context.Background(), 3); err != nil {
		t.Fatalf("third connect = %v", err)
	}
	col.waitFor(t, func(ev engine.Event) bool { s, ok := ev.(engine.SelfNumbers); return ok && s.Epoch == 3 })
	unpaired, _ := newFake(t, mustScript(t, `{"steps": []}`), fake.Options{})
	if err := unpaired.Connect(context.Background(), 1); !errors.Is(err, fake.ErrNotPaired) {
		t.Fatalf("Connect unpaired = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.Connect(ctx, 4); !errors.Is(err, context.Canceled) {
		t.Fatalf("Connect with a cancelled context = %v", err)
	}
}

func TestDefaultScriptPlayback(t *testing.T) {
	s := fast(fake.DefaultScript())
	s.Paired = true
	c, col := newFake(t, s, fake.Options{})
	if err := c.Connect(context.Background(), 7); err != nil {
		t.Fatal(err)
	}
	events := col.waitData(t, defaultEvents)
	alice, _ := engine.ParticipantFromPhone("+15550100021")
	self, _ := engine.ParticipantFromPhone(owner)
	bank, _ := engine.ParticipantFromAddress("EXAMPLEBANK")
	first := events[0].(engine.Conversation)
	if first.Chat.String() != "gm:1001" || first.Group || first.Protocol != engine.ProtocolRCS || len(first.Participants) != 2 {
		t.Fatalf("first conversation = %+v", first)
	}
	if !first.Participants[0].Self || first.Participants[0].ID != self || first.Participants[1].ID != alice || first.Participants[1].Key != "p1" {
		t.Fatalf("participants = %+v", first.Participants)
	}
	if g := events[2].(engine.Conversation); !g.Group || len(g.Participants) != 3 || g.Name != "Weekend plans" {
		t.Fatalf("group = %+v", g)
	}
	in := events[3].(engine.Message)
	if in.Sender != alice || in.SenderKey != "p1" || in.FromMe || in.Protocol != engine.ProtocolRCS || in.Text == "" || in.Fingerprint == "" || in.Timestamp.IsZero() {
		t.Fatalf("incoming message = %+v", in)
	}
	out := events[4].(engine.Message)
	if !out.FromMe || out.Sender != self || out.SenderKey != "self" || out.ReplyTo != "m-1001-1" {
		t.Fatalf("outgoing message = %+v", out)
	}
	if sms := events[5].(engine.Message); sms.Protocol != engine.ProtocolSMS {
		t.Fatalf("sms = %+v", sms)
	}
	withMedia := events[7].(engine.Message)
	if len(withMedia.Attachments) != 1 || withMedia.Attachments[0].Pending() || withMedia.Attachments[0].Kind != engine.MediaImage || withMedia.Attachments[0].Name != "map.png" {
		t.Fatalf("media message = %+v", withMedia)
	}
	rc, err := c.FetchMedia(context.Background(), withMedia.Attachments[0].Media)
	if err != nil {
		t.Fatal(err)
	}
	png, _ := io.ReadAll(rc)
	if !bytes.HasPrefix(png, []byte("\x89PNG")) || int64(len(png)) != withMedia.Attachments[0].Size {
		t.Fatalf("fixture = %d bytes", len(png))
	}
	edit := events[8].(engine.Edit)
	if edit.ID != "m-1001-2" || !edit.FromMe || edit.Fingerprint == out.Fingerprint {
		t.Fatalf("edit = %+v", edit)
	}
	if rv := events[10].(engine.Revoke); rv.ID != "m-1002-1" || rv.Chat.String() != "gm:1002" {
		t.Fatalf("revoke = %+v", rv)
	}
	fallback := events[11].(engine.Conversation)
	if fallback.Chat.String() != "gm:1004" || fallback.Protocol != engine.ProtocolSMS || fallback.Participants[1].ID != alice {
		t.Fatalf("fallback conversation = %+v", fallback)
	}
	if m := events[14].(engine.Message); m.Sender != bank {
		t.Fatalf("short code sender = %+v", m)
	}
	for i, word := range []string{"headlamp", "lighthouse", "glacier"} {
		m := events[15+i].(engine.Message)
		if m.Chat.String() != "gm:1001" || m.FromMe || m.Sender != alice || m.Redelivered || !regexp.MustCompile(`\b`+word+`\b`).MatchString(m.Text) {
			t.Fatalf("searchable message %q = %+v", word, m)
		}
	}
	other, _ := engine.NewMedia("fake-media-nope", bytes.Repeat([]byte{1}, 32), "", 1, engine.MediaFile)
	if _, err := c.FetchMedia(context.Background(), other); !errors.Is(err, fake.ErrUnknownMedia) {
		t.Fatalf("unknown media = %v", err)
	}
	wrongKey, _ := engine.NewMedia(withMedia.Attachments[0].Media.ID(), bytes.Repeat([]byte{1}, 32), "", 1, engine.MediaFile)
	if _, err := c.FetchMedia(context.Background(), wrongKey); !errors.Is(err, fake.ErrUnknownMedia) {
		t.Fatalf("wrong key = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.FetchMedia(ctx, withMedia.Attachments[0].Media); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled fetch = %v", err)
	}
}

func TestRefusedStepIsRedeliveredAfterReconnect(t *testing.T) {
	s := fast(mustScript(t, script(conv1, `{"message": {"chat": "1", "id": "a", "from": "+15550100021", "text": "x"}}`, `{"message": {"chat": "1", "id": "b", "from": "+15550100021", "text": "y"}}`)))
	s.Paired = true
	c, col := newFake(t, s, fake.Options{})
	refused := 0
	col.refuse = func(ev engine.Event) bool {
		if m, ok := ev.(engine.Message); ok && m.ID == "a" && refused == 0 {
			refused++
			return true
		}
		return false
	}
	if err := c.Connect(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	col.waitData(t, 1)
	time.Sleep(20 * time.Millisecond)
	if got := col.data(); len(got) != 1 {
		t.Fatalf("playback continued past a refusal: %d events", len(got))
	}
	if err := c.Connect(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	events := col.waitData(t, 3)
	if events[1].(engine.Message).ID != "a" || events[2].(engine.Message).ID != "b" {
		t.Fatalf("redelivery order = %+v", events)
	}
}

func TestControlSteps(t *testing.T) {
	s := fast(mustScript(t, script(`{"phone": "unreachable"}`, `{"wait_ms": 2}`, `{"phone": "reachable"}`, `{"disconnect": {}}`, conv1, `{"stop": "replaced"}`, `{"stop": "outdated"}`, `{"stop": "connect_failure"}`, `{"stop": "logged_out"}`)))
	s.Paired, s.NewerVersion = true, true
	c, col := newFake(t, s, fake.Options{})
	if err := c.Connect(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	col.waitFor(t, func(ev engine.Event) bool { return ev == engine.Disconnected{Epoch: 1} })
	var evs []engine.Event
	for _, ev := range col.all() {
		if _, ok := ev.(engine.SessionChanged); !ok {
			evs = append(evs, ev)
		}
	}
	if evs[1] != (engine.PhoneUnreachable{Epoch: 1}) || evs[2] != (engine.PhoneReachable{Epoch: 1}) {
		t.Fatalf("phone events = %+v", evs)
	}
	wants := []engine.Event{engine.Replaced{Epoch: 2}, engine.Outdated{Epoch: 3}, engine.ConnectFailure{Epoch: 4}, engine.LoggedOut{Epoch: 5}}
	for i, want := range wants {
		if err := c.Connect(context.Background(), uint64(i+2)); err != nil {
			t.Fatal(err)
		}
		col.waitFor(t, func(ev engine.Event) bool { return ev == want })
	}
	if len(col.data()) != 1 {
		t.Fatalf("the conversation was replayed: %+v", col.data())
	}
}

func TestPairQR(t *testing.T) {
	s := fast(mustScript(t, `{"qr_refreshes": 3, "pair": {"outcome": "success", "delay_ms": 8}, "steps": []}`))
	c, col := newFake(t, s, fake.Options{})
	other, _ := newFake(t, s, fake.Options{})
	qr, expires, err := c.PairQR(context.Background(), 9)
	if err != nil || qr == "" || !expires.After(time.Now()) {
		t.Fatalf("PairQR = %q, %v, %v", qr, expires, err)
	}
	if again, _, _ := other.PairQR(context.Background(), 9); again == qr {
		t.Fatal("two runs issued the same QR payload")
	}
	col.waitFor(t, func(ev engine.Event) bool { p, ok := ev.(engine.Paired); return ok && p.Epoch == 9 })
	var refreshes []string
	for _, ev := range col.all() {
		if q, ok := ev.(engine.PairingQR); ok && q.Epoch == 9 {
			refreshes = append(refreshes, q.Payload)
			if q.ExpiresAt.IsZero() {
				t.Fatal("a refreshed QR payload has no expiry")
			}
		}
	}
	if len(refreshes) != 3 || refreshes[0] == qr || refreshes[0] == refreshes[1] {
		t.Fatalf("refreshes = %v (first %q)", refreshes, qr)
	}
	if !c.Paired() || len(c.Numbers()) != 0 {
		t.Fatal("pairing did not store a session with unknown numbers")
	}
	if _, _, err := c.PairQR(context.Background(), 10); !errors.Is(err, engine.ErrAlreadyPaired) {
		t.Fatalf("PairQR while paired = %v", err)
	}
}

func TestPairingCancelledNeverCommits(t *testing.T) {
	s := fast(mustScript(t, `{"pair": {"outcome": "success", "delay_ms": 30}, "steps": []}`))
	c, col := newFake(t, s, fake.Options{})
	ctx, cancel := context.WithCancel(context.Background())
	if _, _, err := c.PairQR(ctx, 1); err != nil {
		t.Fatal(err)
	}
	cancel()
	time.Sleep(60 * time.Millisecond)
	if c.Paired() || len(col.all()) != 0 {
		t.Fatal("a cancelled pairing committed")
	}
	if _, _, err := c.PairQR(ctx, 2); !errors.Is(err, context.Canceled) {
		t.Fatalf("PairQR with a cancelled context = %v", err)
	}
}

func TestPairGoogle(t *testing.T) {
	c, col := newFake(t, fast(mustScript(t, `{"steps": []}`)), fake.Options{})
	if _, err := c.PairGoogle(context.Background(), 1, nil); !errors.Is(err, engine.ErrInvalidCookies) {
		t.Fatalf("PairGoogle without cookies = %v", err)
	}
	emoji, err := c.PairGoogle(context.Background(), 2, map[string]string{"SID": "x"})
	if err != nil || emoji == "" {
		t.Fatalf("PairGoogle = %q, %v", emoji, err)
	}
	col.waitFor(t, func(ev engine.Event) bool { p, ok := ev.(engine.Paired); return ok && p.Epoch == 2 })
	col.waitFor(t, func(ev engine.Event) bool { return ev == engine.SessionChanged{} })
	if err := c.Logout(context.Background()); err != nil || c.Paired() {
		t.Fatalf("Logout = %v, paired %v", err, c.Paired())
	}
	if _, err := c.PairGoogle(context.Background(), 3, map[string]string{"SID": "x"}); err != nil {
		t.Fatalf("PairGoogle after Logout = %v", err)
	}
	col.waitFor(t, func(ev engine.Event) bool { p, ok := ev.(engine.Paired); return ok && p.Epoch == 3 })
	unpair := c.Detach()
	if sess, _ := c.Session(); sess != nil || c.Paired() {
		t.Fatal("Detach kept the session")
	}
	if err := unpair(context.Background()); err != nil {
		t.Fatalf("unpair after Detach = %v", err)
	}
	seen := map[string]bool{}
	for i := range 20 {
		f, _ := newFake(t, fast(mustScript(t, `{"steps": []}`)), fake.Options{})
		e, err := f.PairGoogle(context.Background(), uint64(i+1), map[string]string{"SID": "x"})
		if err != nil {
			t.Fatal(err)
		}
		seen[e] = true
	}
	if len(seen) < 2 {
		t.Fatalf("twenty runs issued the same emoji: %v", seen)
	}
}

func TestPairTimeoutOutcome(t *testing.T) {
	c, col := newFake(t, fast(mustScript(t, `{"pair": {"outcome": "timeout", "delay_ms": 5}, "steps": []}`)), fake.Options{})
	if _, _, err := c.PairQR(context.Background(), 4); err != nil {
		t.Fatal(err)
	}
	col.waitFor(t, func(ev engine.Event) bool {
		f, ok := ev.(engine.PairingFailed)
		return ok && f.Epoch == 4 && f.Reason == engine.RejectTimeout
	})
	if c.Paired() {
		t.Fatal("a timed out pairing stored a session")
	}
}

func TestSendOutcomes(t *testing.T) {
	chat, _ := engine.NewChatID("1")
	unknown, _ := engine.NewChatID("404")
	for _, tt := range []struct {
		send string
		want error
		code string
	}{
		{send: ``},
		{send: `"send": {"outcome": "sent", "delay_ms": 2},`},
		{send: `"send": {"outcome": "rejected", "code": "failure_4"},`, want: engine.ErrRejected, code: "failure_4"},
		{send: `"send": {"outcome": "unknown"},`, want: engine.ErrOutcomeUnknown},
		{send: `"send": {"outcome": "recipient_unavailable"},`, want: engine.ErrRecipientUnavailable},
		{send: `"send": {"outcome": "not_connected"},`, want: engine.ErrNotConnected},
	} {
		s := fast(mustScript(t, `{"paired": true, `+tt.send+` "steps": [`+conv1+`]}`))
		c, col := newFake(t, s, fake.Options{})
		req := engine.SendRequest{ID: "send-1", Chat: chat, Text: "hello"}
		if _, err := c.Send(context.Background(), req); !errors.Is(err, engine.ErrNotConnected) {
			t.Fatalf("Send before connecting = %v", err)
		}
		if err := c.Connect(context.Background(), 1); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Send(context.Background(), engine.SendRequest{ID: "x", Chat: unknown, Text: "x"}); !errors.Is(err, engine.ErrRecipientUnavailable) {
			t.Fatalf("Send to an unknown chat = %v", err)
		}
		sent, err := c.Send(context.Background(), req)
		if tt.want == nil {
			if err != nil || sent.ID != "send-1" || sent.Chat != chat {
				t.Fatalf("Send = %+v, %v", sent, err)
			}
			echo := col.waitFor(t, func(ev engine.Event) bool { m, ok := ev.(engine.Message); return ok && m.SendID == "send-1" }).(engine.Message)
			if !echo.FromMe || echo.Text != "hello" || echo.Chat != chat {
				t.Fatalf("echo = %+v", echo)
			}
			continue
		}
		if !errors.Is(err, tt.want) || engine.RejectionCode(err) != tt.code {
			t.Fatalf("Send = %v, want %v with code %q", err, tt.want, tt.code)
		}
	}
	slow := fast(mustScript(t, `{"paired": true, "send": {"outcome": "sent", "delay_ms": 1000}, "steps": [`+conv1+`]}`))
	c, _ := newFake(t, slow, fake.Options{})
	if err := c.Connect(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	if _, err := c.Send(ctx, engine.SendRequest{ID: "s", Chat: chat, Text: "x"}); !errors.Is(err, engine.ErrOutcomeUnknown) {
		t.Fatalf("Send cut short = %v", err)
	}
}

func TestScriptedTimestampsAndRedelivery(t *testing.T) {
	s := fast(mustScript(t, script(conv1,
		`{"message": {"chat": "1", "id": "a", "from": "+15550100021", "text": "x", "ts": "2026-11-02T10:00:01+01:00"}}`,
		`{"edit": {"chat": "1", "id": "a", "text": "y", "ts": "2026-11-02T09:00:02Z"}}`,
		`{"revoke": {"chat": "1", "id": "a", "ts": "2026-11-02T09:00:03Z"}}`,
		`{"redeliver": {"chat": "1", "id": "a"}}`)))
	s.Paired = true
	c, col := newFake(t, s, fake.Options{})
	if err := c.Connect(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	events := col.waitData(t, 5)
	at := func(sec int) time.Time { return time.Date(2026, 11, 2, 9, 0, sec, 0, time.UTC) }
	first, again := events[1].(engine.Message), events[4].(engine.Message)
	if !first.Timestamp.Equal(at(1)) || first.Timestamp.Location() != time.UTC || first.Redelivered {
		t.Fatalf("message = %+v", first)
	}
	if e := events[2].(engine.Edit); !e.Timestamp.Equal(at(2)) {
		t.Fatalf("edit = %+v", e)
	}
	if r := events[3].(engine.Revoke); !r.Timestamp.Equal(at(3)) {
		t.Fatalf("revoke = %+v", r)
	}
	if !again.Redelivered || again.ID != "a" || again.Text != "x" || !again.Timestamp.Equal(at(1)) {
		t.Fatalf("redelivered = %+v", again)
	}
}

func TestSessionCarriesTheScriptPosition(t *testing.T) {
	src := script(conv1, `{"message": {"chat": "1", "id": "a", "from": "+15550100021", "text": "x"}}`, `{"wait_ms": 60000}`, `{"message": {"chat": "1", "id": "b", "from": "+15550100021", "text": "y"}}`)
	s := fast(mustScript(t, src))
	s.Paired = true
	c, col := newFake(t, s, fake.Options{})
	if err := c.Connect(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	col.waitData(t, 2)
	changed := 0
	for _, ev := range col.all() {
		if _, ok := ev.(engine.SessionChanged); ok {
			changed++
		}
	}
	if changed < 2 {
		t.Fatalf("%d SessionChanged events after two taken steps, want one per step", changed)
	}
	sess, err := c.Session()
	if err != nil {
		t.Fatal(err)
	}
	c.Disconnect()
	restored, rcol := newFake(t, fast(mustScript(t, src)), fake.Options{Session: sess})
	if err := restored.Connect(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	if got := rcol.data(); len(got) != 0 {
		t.Fatalf("the restored fake played %+v again instead of resuming in the wait", got)
	}
}

func TestAttachmentFetchFailures(t *testing.T) {
	data := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 64))
	att := func(id, fetch string) string {
		return `{"message": {"chat": "1", "id": "` + id + `", "from": "+15550100021", "attachment": {"mime_type": "image/png", "data_base64": "` + data + `", "fetch": "` + fetch + `"}}}`
	}
	s := fast(mustScript(t, script(conv1, att("ok", ""), att("corrupt", "corrupt"), att("gone", "gone"), att("later", "unavailable"))))
	s.Paired = true
	c, col := newFake(t, s, fake.Options{})
	if err := c.Connect(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	events := col.waitData(t, 5)
	media := func(i int) engine.Media { return events[i].(engine.Message).Attachments[0].Media }
	body, err := c.FetchMedia(context.Background(), media(1))
	if err != nil {
		t.Fatal(err)
	}
	if b, err := io.ReadAll(body); err != nil || len(b) != 64 {
		t.Fatalf("intact attachment = %d bytes, %v", len(b), err)
	}
	body, err = c.FetchMedia(context.Background(), media(2))
	if err != nil {
		t.Fatal(err)
	}
	if b, err := io.ReadAll(body); !errors.Is(err, fake.ErrCorruptMedia) || len(b) != 32 {
		t.Fatalf("corrupt attachment = %d bytes, %v", len(b), err)
	}
	if _, err := c.FetchMedia(context.Background(), media(3)); !errors.Is(err, fake.ErrUnknownMedia) {
		t.Fatalf("gone attachment = %v", err)
	}
	if _, err := c.FetchMedia(context.Background(), media(4)); !errors.Is(err, fake.ErrMediaUnavailable) {
		t.Fatalf("unavailable attachment = %v", err)
	}
}

func TestNumbersUnknownHidesSelf(t *testing.T) {
	s := fast(mustScript(t, `{"paired": true, "numbers_unknown": true, "steps": [`+conv1+`, {"message": {"chat": "1", "id": "a", "from_me": true, "text": "x"}}]}`))
	c, col := newFake(t, s, fake.Options{})
	if err := c.Connect(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	events := col.waitData(t, 2)
	if !events[0].(engine.Conversation).Participants[0].ID.IsZero() || !events[1].(engine.Message).Sender.IsZero() {
		t.Fatalf("the self number leaked: %+v", events)
	}
	for _, ev := range col.all() {
		if _, ok := ev.(engine.SelfNumbers); ok {
			t.Fatal("numbers_unknown emitted SelfNumbers")
		}
	}
}

func TestFixtureIsAPNG(t *testing.T) {
	for _, step := range fake.DefaultScript().Steps {
		if step.Message != nil && step.Message.Attachment != nil {
			data, err := base64.StdEncoding.DecodeString(step.Message.Attachment.DataBase64)
			if err != nil || !bytes.HasPrefix(data, []byte("\x89PNG\r\n\x1a\n")) || len(data) > 1024 {
				t.Fatalf("fixture is not a small PNG: %d bytes, %v", len(data), err)
			}
		}
	}
}

func incoming(col *collector) []engine.Message {
	var out []engine.Message
	for _, ev := range col.all() {
		if m, ok := ev.(engine.Message); ok && !m.FromMe {
			out = append(out, m)
		}
	}
	return out
}

func TestPingIsAnsweredWithPong(t *testing.T) {
	chat, _ := engine.NewChatID("1")
	alice, _ := engine.ParticipantFromPhone("+15550100021")
	c, col := newFake(t, fast(mustScript(t, `{"paired": true, "pong": true, "steps": [`+conv1+`]}`)), fake.Options{})
	if err := c.Connect(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	col.waitData(t, 1)
	start := time.Now()
	if _, err := c.Send(context.Background(), engine.SendRequest{ID: "send-1", Chat: chat, Text: "ping 42"}); err != nil {
		t.Fatal(err)
	}
	pong := col.waitFor(t, func(ev engine.Event) bool { m, ok := ev.(engine.Message); return ok && !m.FromMe }).(engine.Message)
	if elapsed := time.Since(start); elapsed < 250*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("the pong arrived %v after the send, want about 300 ms", elapsed)
	}
	if pong.Text != "pong: ping 42" || pong.Chat != chat || pong.Sender != alice || pong.SenderKey != "p1" || pong.SendID != "" || pong.ID == "" || pong.Fingerprint == "" || pong.Timestamp.IsZero() || pong.Protocol != engine.ProtocolSMS {
		t.Fatalf("pong = %+v", pong)
	}
	var order []bool
	for _, ev := range col.data() {
		if m, ok := ev.(engine.Message); ok {
			order = append(order, m.FromMe)
		}
	}
	if len(order) != 2 || !order[0] || order[1] {
		t.Fatalf("want the echo, then the pong: from_me %v", order)
	}
	for i, text := range []string{"Ping", " ping", "PING me", "hello ping", "pong"} {
		if _, err := c.Send(context.Background(), engine.SendRequest{ID: fmt.Sprintf("other-%d", i), Chat: chat, Text: text}); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(600 * time.Millisecond)
	if got := incoming(col); len(got) != 1 {
		t.Fatalf("texts that do not start with ping were answered: %+v", got)
	}
}

func TestNoPongWithoutASentPing(t *testing.T) {
	chat, _ := engine.NewChatID("1")
	ping := engine.SendRequest{ID: "send-1", Chat: chat, Text: "ping"}
	for _, src := range []string{
		`{"paired": true, "steps": [` + conv1 + `]}`,
		`{"paired": true, "pong": false, "steps": [` + conv1 + `]}`,
		`{"paired": true, "pong": true, "send": {"outcome": "rejected", "code": "failure_4"}, "steps": [` + conv1 + `]}`,
		`{"paired": true, "pong": true, "send": {"outcome": "unknown"}, "steps": [` + conv1 + `]}`,
		`{"paired": true, "pong": true, "send": {"outcome": "recipient_unavailable"}, "steps": [` + conv1 + `]}`,
		`{"paired": true, "pong": true, "send": {"outcome": "not_connected"}, "steps": [` + conv1 + `]}`,
	} {
		c, col := newFake(t, fast(mustScript(t, src)), fake.Options{})
		if _, err := c.Send(context.Background(), ping); !errors.Is(err, engine.ErrNotConnected) {
			t.Fatalf("%s: Send before connecting = %v", src, err)
		}
		if err := c.Connect(context.Background(), 1); err != nil {
			t.Fatal(err)
		}
		_, _ = c.Send(context.Background(), ping)
		time.Sleep(450 * time.Millisecond)
		if got := incoming(col); len(got) != 0 {
			t.Fatalf("%s: a ping was answered with %+v", src, got)
		}
	}
	if mustScript(t, `{"steps": []}`).Pong || !mustScript(t, `{"pong": true, "steps": []}`).Pong {
		t.Fatal("pong must be off unless the script sets it")
	}
}

func TestPendingPongDoesNotSurviveADisconnectOrRestart(t *testing.T) {
	chat, _ := engine.NewChatID("1")
	src := `{"paired": true, "pong": true, "steps": [` + conv1 + `]}`
	c, col := newFake(t, fast(mustScript(t, src)), fake.Options{})
	if err := c.Connect(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	col.waitData(t, 1)
	if _, err := c.Send(context.Background(), engine.SendRequest{ID: "send-1", Chat: chat, Text: "ping"}); err != nil {
		t.Fatal(err)
	}
	sess, err := c.Session()
	if err != nil {
		t.Fatal(err)
	}
	c.Disconnect()
	if err := c.Connect(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	restored, rcol := newFake(t, fast(mustScript(t, src)), fake.Options{Session: sess})
	if err := restored.Connect(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	time.Sleep(600 * time.Millisecond)
	if got := append(incoming(col), incoming(rcol)...); len(got) != 0 {
		t.Fatalf("a pending pong outlived its connection: %+v", got)
	}
}

func TestDefaultScriptAnswersPings(t *testing.T) {
	s := fast(fake.DefaultScript())
	s.Paired = true
	c, col := newFake(t, s, fake.Options{})
	if err := c.Connect(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	col.waitData(t, defaultEvents)
	group, _ := engine.NewChatID("1003")
	if _, err := c.Send(context.Background(), engine.SendRequest{ID: "send-1", Chat: group, Text: "ping the group"}); err != nil {
		t.Fatal(err)
	}
	alice, _ := engine.ParticipantFromPhone("+15550100021")
	pong := col.waitFor(t, func(ev engine.Event) bool {
		m, ok := ev.(engine.Message)
		return ok && m.Text == "pong: ping the group"
	}).(engine.Message)
	if pong.Chat != group || pong.FromMe || pong.Sender != alice || pong.Protocol != engine.ProtocolRCS {
		t.Fatalf("pong in the group = %+v", pong)
	}
}
