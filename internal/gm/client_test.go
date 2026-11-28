package gm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/util/pblite"
	"google.golang.org/protobuf/proto"

	"github.com/comms-broker/gm-runner/internal/engine"
)

type fakeGoogle struct {
	mu         sync.Mutex
	streams    chan *io.PipeWriter
	acked      []ackRecord
	paths      []string
	auth       *libgm.AuthData
	stream     *io.PipeWriter
	answers    map[gmproto.ActionType]func([]byte) proto.Message
	media      []byte
	mediaHTTP  int
	revokeHTTP int
}

type ackRecord struct {
	id string
	at time.Time
}

func newFakeGoogle() *fakeGoogle { return &fakeGoogle{streams: make(chan *io.PipeWriter, 8)} }

func respond(req *http.Request, code int, body io.ReadCloser) *http.Response {
	h := http.Header{}
	h.Set("Content-Type", "application/json+protobuf")
	return &http.Response{StatusCode: code, Header: h, Body: body, Request: req}
}

func (g *fakeGoogle) RoundTrip(req *http.Request) (*http.Response, error) {
	g.mu.Lock()
	g.paths = append(g.paths, req.URL.Path)
	g.mu.Unlock()
	switch path := req.URL.Path; {
	case strings.HasSuffix(path, receivePath):
		pr, pw := io.Pipe()
		g.mu.Lock()
		g.stream = pw
		g.mu.Unlock()
		g.streams <- pw
		return respond(req, http.StatusOK, pr), nil
	case strings.HasSuffix(path, "/SendMessage"):
		g.answer(req)
		return respond(req, http.StatusOK, io.NopCloser(strings.NewReader("[]"))), nil
	case strings.HasSuffix(path, "/RevokeRelayPairing"):
		g.mu.Lock()
		code := g.revokeHTTP
		g.mu.Unlock()
		if code == 0 {
			code = http.StatusOK
		}
		return respond(req, code, io.NopCloser(strings.NewReader("[]"))), nil
	case strings.HasSuffix(path, "/upload") && req.Method == http.MethodGet:
		g.mu.Lock()
		media, code := g.media, g.mediaHTTP
		g.mu.Unlock()
		if code == 0 {
			code = http.StatusOK
		}
		return respond(req, code, io.NopCloser(bytes.NewReader(media))), nil
	case strings.HasSuffix(path, ackPath):
		body, _ := io.ReadAll(req.Body)
		var ack gmproto.AckMessageRequest
		if pblite.Unmarshal(body, &ack) != nil {
			return respond(req, http.StatusBadRequest, io.NopCloser(strings.NewReader("[]"))), nil
		}
		g.mu.Lock()
		for _, a := range ack.GetAcks() {
			g.acked = append(g.acked, ackRecord{id: a.GetRequestID(), at: time.Now()})
		}
		g.mu.Unlock()
		return respond(req, http.StatusOK, io.NopCloser(strings.NewReader("[]"))), nil
	}
	return respond(req, http.StatusNotFound, io.NopCloser(strings.NewReader(""))), nil
}

func (g *fakeGoogle) answer(req *http.Request) {
	body, _ := io.ReadAll(req.Body)
	var out gmproto.OutgoingRPCMessage
	if pblite.Unmarshal(body, &out) != nil {
		return
	}
	var data gmproto.OutgoingRPCData
	if proto.Unmarshal(out.GetData().GetMessageData(), &data) != nil {
		return
	}
	g.mu.Lock()
	fn, auth, stream := g.answers[data.GetAction()], g.auth, g.stream
	g.mu.Unlock()
	if fn == nil || auth == nil || stream == nil {
		return
	}
	plain, err := auth.RequestCrypto.Decrypt(data.GetEncryptedProtoData())
	if err != nil {
		return
	}
	reply, _ := proto.Marshal(fn(plain))
	enc, _ := auth.RequestCrypto.Encrypt(reply)
	msg, _ := proto.Marshal(&gmproto.RPCMessageData{SessionID: data.GetRequestID(), Action: data.GetAction(), EncryptedData: enc})
	chunk, _ := pblite.Marshal(&gmproto.LongPollingPayload{Data: &gmproto.IncomingRPCMessage{ResponseID: "r-" + data.GetRequestID(), BugleRoute: gmproto.BugleRoute_DataEvent, MessageData: msg}})
	go func() { _, _ = stream.Write(chunk) }()
}

func (g *fakeGoogle) ackedAt(id string) (time.Time, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, a := range g.acked {
		if a.id == id {
			return a.at, true
		}
	}
	return time.Time{}, false
}

func dataChunk(t *testing.T, auth *libgm.AuthData, responseID string, msg *gmproto.Message) []byte {
	t.Helper()
	plain, err := proto.Marshal(&gmproto.UpdateEvents{Event: &gmproto.UpdateEvents_MessageEvent{MessageEvent: &gmproto.MessageEvent{Data: []*gmproto.Message{msg}}}})
	if err != nil {
		t.Fatal(err)
	}
	enc, err := auth.RequestCrypto.Encrypt(plain)
	if err != nil {
		t.Fatal(err)
	}
	data, err := proto.Marshal(&gmproto.RPCMessageData{SessionID: "server-session", Action: gmproto.ActionType_GET_UPDATES, EncryptedData: enc})
	if err != nil {
		t.Fatal(err)
	}
	chunk, err := pblite.Marshal(&gmproto.LongPollingPayload{Data: &gmproto.IncomingRPCMessage{ResponseID: responseID, BugleRoute: gmproto.BugleRoute_DataEvent, MessageData: data}})
	if err != nil {
		t.Fatal(err)
	}
	return chunk
}

func storedClient(t *testing.T, rt http.RoundTripper) (*Client, *libgm.AuthData) {
	t.Helper()
	auth := pairedAuth()
	sess, err := encodeSession(auth, []string{selfNumber})
	if err != nil {
		t.Fatal(err)
	}
	c, err := New(Options{Session: sess, Transport: rt})
	if err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	restored := c.auth
	c.mu.Unlock()
	return c, restored
}

func TestDeliveryGatesTheProtocolAck(t *testing.T) {
	for _, tt := range []struct {
		name   string
		accept bool
		block  bool
	}{
		{name: "taken"},
		{name: "taken after a slow write", block: true},
		{name: "refused"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			accept := tt.name != "refused"
			google := newFakeGoogle()
			c, auth := storedClient(t, google)
			var handedAt time.Time
			var mu sync.Mutex
			release := make(chan struct{})
			got := make(chan engine.Message, 1)
			c.OnEvent(func(ev engine.Event) bool {
				m, ok := ev.(engine.Message)
				if !ok {
					return true
				}
				if tt.block {
					<-release
				}
				mu.Lock()
				handedAt = time.Now()
				mu.Unlock()
				got <- m
				return accept
			})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			defer c.Disconnect()
			done := make(chan error, 1)
			go func() { done <- c.Connect(ctx, 1) }()
			stream := <-google.streams
			if _, err := stream.Write([]byte("[[")); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatalf("Connect: %v", err)
			}
			msg := &gmproto.Message{MessageID: "m-1", ConversationID: "11", ParticipantID: "5", MessageStatus: status(gmproto.MessageStatusType_INCOMING_COMPLETE), Timestamp: ts.UnixMicro(), MessageInfo: []*gmproto.MessageInfo{text("hello")}}
			go func() { _, _ = stream.Write(dataChunk(t, auth, "resp-1", msg)) }()
			if tt.block {
				time.Sleep(3 * time.Second)
				if _, acked := google.ackedAt("resp-1"); acked {
					t.Fatal("the message was acknowledged while the handler was still writing it")
				}
				close(release)
			}
			m := <-got
			if m.ID != "m-1" || m.Text != "hello" {
				t.Fatalf("delivered %+v", m)
			}
			deadline := time.Now().Add(8 * time.Second)
			if !accept {
				deadline = time.Now().Add(5500 * time.Millisecond)
			}
			for time.Now().Before(deadline) {
				if _, ok := google.ackedAt("resp-1"); ok {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			at, acked := google.ackedAt("resp-1")
			mu.Lock()
			handed := handedAt
			mu.Unlock()
			switch {
			case accept && !acked:
				t.Fatal("a taken message was never acknowledged")
			case accept && at.Before(handed):
				t.Fatal("the acknowledgement reached the server before the handler returned")
			case !accept && acked:
				t.Fatal("a refused message was acknowledged")
			}
		})
	}
}

func TestConnectOpensAndClassifies(t *testing.T) {
	google := newFakeGoogle()
	c, _ := storedClient(t, google)
	defer c.Disconnect()
	var mu sync.Mutex
	var seen []engine.Event
	c.OnEvent(func(ev engine.Event) bool {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, ev)
		return true
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Connect(ctx, 3) }()
	stream := <-google.streams
	_, _ = stream.Write([]byte("[["))
	if err := <-done; err != nil {
		t.Fatalf("Connect = %v", err)
	}
	c.mu.Lock()
	cn := c.conn
	c.mu.Unlock()
	c.dispatch(cn, &events.PhoneNotResponding{})
	c.dispatch(cn, &gmproto.Settings{SIMCards: []*gmproto.SIMCard{{SIMData: &gmproto.SIMData{InternationalPhoneNumber: "+15550100011"}}}})
	c.dispatch(cn, &events.ListenTemporaryError{Error: errors.New("eof")})
	mu.Lock()
	got := append([]engine.Event(nil), seen...)
	mu.Unlock()
	if len(got) < 4 || got[0] != (engine.PhoneUnreachable{Epoch: 3}) || got[1] != (engine.SessionChanged{}) || got[3] != (engine.Disconnected{Epoch: 3}) {
		t.Fatalf("events = %+v", got)
	}
	if sn, ok := got[2].(engine.SelfNumbers); !ok || len(sn.Numbers) != 1 || !sn.Complete || sn.Epoch != 3 {
		t.Fatalf("self numbers = %+v", got[2])
	}
	if n := c.Numbers(); len(n) != 2 {
		t.Fatalf("stored numbers = %v, want both", n)
	}
	if !cn.gate.isTainted() {
		t.Fatal("a failed connection kept acknowledging")
	}
	cancel()
	c.Disconnect()
	c.dispatch(cn, &events.PhoneRespondingAgain{})
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != len(got) {
		t.Fatal("an event from a superseded connection was forwarded")
	}
}

func TestConnectFailsBeforeOpen(t *testing.T) {
	for _, tt := range []struct {
		name string
		evt  any
		want error
	}{
		{"credentials", &events.ListenFatalError{Error: httpErr(401)}, engine.ErrLoggedOut},
		{"fatal", &events.ListenFatalError{Error: errors.New("not logged in")}, engine.ErrConnectRejected},
	} {
		t.Run(tt.name, func(t *testing.T) {
			blocked := &blockingGoogle{fakeGoogle: newFakeGoogle(), opened: make(chan struct{})}
			c, _ := storedClient(t, blocked)
			defer c.Disconnect()
			done := make(chan error, 1)
			go func() { done <- c.Connect(context.Background(), 1) }()
			<-blocked.opened
			var cn *connection
			for cn == nil {
				c.mu.Lock()
				cn = c.conn
				c.mu.Unlock()
				time.Sleep(time.Millisecond)
			}
			c.dispatch(cn, tt.evt)
			if err := <-done; !errors.Is(err, tt.want) {
				t.Fatalf("Connect = %v, want %v", err, tt.want)
			}
			if c.Paired() != true {
				t.Fatal("the adapter wiped the session on its own")
			}
		})
	}
}

type blockingGoogle struct {
	*fakeGoogle
	opened chan struct{}
	once   sync.Once
}

func (b *blockingGoogle) RoundTrip(req *http.Request) (*http.Response, error) {
	if strings.HasSuffix(req.URL.Path, receivePath) {
		b.once.Do(func() { close(b.opened) })
		<-req.Context().Done()
		return nil, req.Context().Err()
	}
	return b.fakeGoogle.RoundTrip(req)
}

func TestConnectHonoursContext(t *testing.T) {
	blocked := &blockingGoogle{fakeGoogle: newFakeGoogle(), opened: make(chan struct{})}
	c, _ := storedClient(t, blocked)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Connect(ctx, 1) }()
	<-blocked.opened
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Connect = %v", err)
	}
}

func TestClientWithoutSession(t *testing.T) {
	c, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	if c.Paired() || c.Numbers() != nil {
		t.Fatal("a new client claims a session")
	}
	if b, err := c.Session(); b != nil || err != nil {
		t.Fatalf("Session = %q, %v", b, err)
	}
	if err := c.Connect(context.Background(), 1); !errors.Is(err, ErrNotPaired) {
		t.Fatalf("Connect = %v", err)
	}
	if _, err := c.Send(context.Background(), engine.SendRequest{ID: "a", Chat: cid(t, "1"), Text: "x"}); !errors.Is(err, engine.ErrNotConnected) {
		t.Fatalf("Send = %v", err)
	}
	m, _ := engine.NewMedia("x", mediaKey, "", 1, engine.MediaFile)
	if _, err := c.FetchMedia(context.Background(), m); !errors.Is(err, ErrNotPaired) {
		t.Fatalf("FetchMedia = %v", err)
	}
	if err := c.Logout(context.Background()); err != nil {
		t.Fatalf("Logout = %v", err)
	}
	if _, err := c.PairGoogle(context.Background(), 1, nil); !errors.Is(err, engine.ErrInvalidCookies) {
		t.Fatalf("PairGoogle without cookies = %v", err)
	}
	if _, err := New(Options{Session: []byte("{}")}); !errors.Is(err, ErrBadSession) {
		t.Fatalf("New with a bad session = %v", err)
	}
}

func TestStoredSessionAndWipe(t *testing.T) {
	c, _ := storedClient(t, newFakeGoogle())
	if !c.Paired() || len(c.Numbers()) != 1 {
		t.Fatal("the stored session was not restored")
	}
	sess, err := c.Session()
	if err != nil || !bytes.Contains(sess, []byte(`"v":1`)) {
		t.Fatalf("Session = %v", err)
	}
	changed := 0
	c.OnEvent(func(ev engine.Event) bool {
		if ev == (engine.SessionChanged{}) {
			changed++
		}
		return true
	})
	if _, _, err := c.PairQR(context.Background(), 1); !errors.Is(err, engine.ErrAlreadyPaired) {
		t.Fatalf("PairQR while paired = %v", err)
	}
	c.Wipe()
	c.Wipe()
	if c.Paired() || changed != 1 {
		t.Fatalf("Wipe: paired %v, %d session changes", c.Paired(), changed)
	}
}

func TestDeliverRefusesOnTaintedConnection(t *testing.T) {
	c, _ := storedClient(t, newFakeGoogle())
	cn, gate := testConnection(t, c)
	calls := 0
	c.OnEvent(func(engine.Event) bool { calls++; return true })
	conv := directRCS()
	c.dispatch(cn, conv)
	if calls != 2 {
		t.Fatalf("conversation produced %d events, want SelfNumbers and Conversation", calls)
	}
	gate.taint()
	c.dispatch(cn, &libgm.WrappedMessage{Message: &gmproto.Message{MessageID: "m", ConversationID: "11", ParticipantID: "5", MessageStatus: status(gmproto.MessageStatusType_INCOMING_COMPLETE), MessageInfo: []*gmproto.MessageInfo{text("x")}}})
	if calls != 2 {
		t.Fatal("a message was handed on over a tainted connection")
	}
	if _, ok := c.seen.get(messageKey(cid(t, "11"), "m")); ok {
		t.Fatal("a refused message was remembered as delivered")
	}
}

func TestEditDetectionAcrossDeliveries(t *testing.T) {
	c, _ := storedClient(t, newFakeGoogle())
	cn, gate := testConnection(t, c)
	var got []engine.Event
	refuse := false
	c.OnEvent(func(ev engine.Event) bool {
		if refuse {
			return false
		}
		got = append(got, ev)
		return true
	})
	msg := func(body string, st gmproto.MessageStatusType) *libgm.WrappedMessage {
		return &libgm.WrappedMessage{Message: &gmproto.Message{MessageID: "m", ConversationID: "11", ParticipantID: "5", MessageStatus: status(st), MessageInfo: []*gmproto.MessageInfo{text(body)}}}
	}
	c.dispatch(cn, directRCS())
	c.dispatch(cn, msg("one", gmproto.MessageStatusType_INCOMING_COMPLETE))
	c.dispatch(cn, msg("one", gmproto.MessageStatusType_INCOMING_DISPLAYED))
	refuse = true
	c.dispatch(cn, msg("two", gmproto.MessageStatusType_INCOMING_COMPLETE))
	refuse = false
	gate.mu.Lock()
	gate.tainted = false
	gate.mu.Unlock()
	c.dispatch(cn, msg("two", gmproto.MessageStatusType_INCOMING_COMPLETE))
	c.dispatch(cn, msg("", gmproto.MessageStatusType_MESSAGE_DELETED))
	var kinds []string
	for _, ev := range got {
		switch e := ev.(type) {
		case engine.Message:
			kinds = append(kinds, "message:"+e.Text)
			if e.Sender != pid(t, aliceNumber) {
				t.Fatalf("sender not resolved from the cached conversation: %+v", e)
			}
		case engine.Edit:
			kinds = append(kinds, "edit:"+e.Text)
		case engine.Revoke:
			kinds = append(kinds, "revoke")
		}
	}
	if strings.Join(kinds, ",") != "message:one,edit:two,revoke" {
		t.Fatalf("sequence = %v", kinds)
	}
}

func TestBoundedMap(t *testing.T) {
	m := newBoundedMap[int](2)
	m.put("a", 1)
	m.put("b", 2)
	m.put("a", 3)
	m.put("c", 4)
	if _, ok := m.get("a"); ok || m.len() != 2 {
		t.Fatal("the oldest entry was not evicted")
	}
	if v, _ := m.get("c"); v != 4 {
		t.Fatal("lost the newest entry")
	}
	m.reset()
	if m.len() != 0 {
		t.Fatal("reset kept entries")
	}
}

func testConnection(t *testing.T, c *Client) (*connection, *ackGate) {
	t.Helper()
	poll := newPoller(false)
	cli, gate := c.newLibgmPoller(pairedAuth(), poll)
	cn := &connection{epoch: 1, cli: cli, gate: gate, poll: poll, ready: make(chan error, 1)}
	c.mu.Lock()
	c.conn = cn
	c.mu.Unlock()
	return cn, gate
}

func TestDeletionsDuringADatabaseSyncAreIgnored(t *testing.T) {
	c, _ := storedClient(t, newFakeGoogle())
	cn, _ := testConnection(t, c)
	var got []engine.Event
	drops := map[engine.DropReason]int{}
	c.OnEvent(func(ev engine.Event) bool {
		if d, ok := ev.(engine.Dropped); ok {
			drops[d.Reason]++
		}
		if engine.IsData(ev) {
			got = append(got, ev)
		}
		return true
	})
	msg := func(id string, st gmproto.MessageStatusType) *libgm.WrappedMessage {
		return &libgm.WrappedMessage{Message: &gmproto.Message{MessageID: id, ConversationID: "11", ParticipantID: "5", MessageStatus: status(st), MessageInfo: []*gmproto.MessageInfo{text("x")}}}
	}
	alert := func(a gmproto.AlertType) *gmproto.UserAlertEvent { return &gmproto.UserAlertEvent{AlertType: a} }
	c.dispatch(cn, directRCS())
	c.dispatch(cn, msg("m1", gmproto.MessageStatusType_INCOMING_COMPLETE))
	c.dispatch(cn, msg("m2", gmproto.MessageStatusType_INCOMING_COMPLETE))
	got = nil
	c.dispatch(cn, alert(gmproto.AlertType_MOBILE_DATABASE_SYNC_STARTED))
	c.dispatch(cn, msg("m1", gmproto.MessageStatusType_MESSAGE_DELETED))
	c.dispatch(cn, msg("m3", gmproto.MessageStatusType_INCOMING_COMPLETE))
	if len(got) != 1 {
		t.Fatalf("during a database sync: %+v, want only the new message", got)
	}
	if _, ok := got[0].(engine.Message); !ok {
		t.Fatalf("during a database sync: %+v", got[0])
	}
	if drops[engine.DropResync] != 1 {
		t.Fatalf("drops = %v, want one resync drop", drops)
	}
	c.dispatch(cn, msg("m4", gmproto.MessageStatusType_TOMBSTONE_PROTOCOL_SWITCH_TO_TEXT))
	c.dispatch(cn, &libgm.WrappedMessage{Message: &gmproto.Message{ConversationID: "11", MessageStatus: status(gmproto.MessageStatusType_INCOMING_COMPLETE)}})
	if drops[engine.DropStatus] != 1 || drops[engine.DropInvalid] != 1 {
		t.Fatalf("drops = %v, want one status and one invalid drop", drops)
	}
	c.dispatch(cn, alert(gmproto.AlertType_MOBILE_DATABASE_SYNC_COMPLETE))
	c.dispatch(cn, msg("m2", gmproto.MessageStatusType_MESSAGE_DELETED))
	if r, ok := got[len(got)-1].(engine.Revoke); !ok || r.ID != "m2" {
		t.Fatalf("after the sync: %+v, want a revocation of m2", got[len(got)-1])
	}
	c.dispatch(cn, alert(gmproto.AlertType_MOBILE_DATABASE_SYNC_STARTED))
	c.mu.Lock()
	c.dbSync = time.Now().Add(-DatabaseSyncLimit)
	c.mu.Unlock()
	before := len(got)
	c.dispatch(cn, msg("m3", gmproto.MessageStatusType_MESSAGE_DELETED))
	if len(got) != before+1 {
		t.Fatal("a sync that never completed kept suppressing deletions past its limit")
	}
	c.dispatch(cn, alert(gmproto.AlertType_MOBILE_DATABASE_SYNC_STARTED))
	c.Wipe()
	if c.syncingDatabase() {
		t.Fatal("a wipe kept the database sync flag")
	}
}

func TestConversationOnAnAbandonedConnectionIsFetchedAgain(t *testing.T) {
	c, _ := storedClient(t, newFakeGoogle())
	old, oldGate := testConnection(t, c)
	calls := 0
	c.OnEvent(func(engine.Event) bool { calls++; return true })
	testConnection(t, c)
	c.dispatch(old, directRCS())
	c.dispatch(old, &gmproto.Conversation{})
	if calls != 0 || !oldGate.isTainted() {
		t.Fatalf("a conversation on an abandoned connection was handed on (%d events) or acknowledged", calls)
	}
	if _, ok := c.stale.get("11"); !ok || c.stale.len() != 1 {
		t.Fatalf("stale conversations = %v, want the abandoned one", c.stale.keys())
	}
}
