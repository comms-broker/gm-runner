package gm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/crypto"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"google.golang.org/protobuf/proto"

	"github.com/comms-broker/gm-runner/internal/engine"
)

func connected(t *testing.T, google *fakeGoogle) *Client {
	t.Helper()
	c, auth := storedClient(t, google)
	google.mu.Lock()
	google.auth = auth
	google.mu.Unlock()
	t.Cleanup(c.Disconnect)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- c.Connect(ctx, 1) }()
	stream := <-google.streams
	if _, err := stream.Write([]byte("[[")); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return c
}

func TestSendThroughLibgm(t *testing.T) {
	google := newFakeGoogle()
	var mu sync.Mutex
	var sent []*gmproto.SendMessageRequest
	status := gmproto.SendMessageResponse_SUCCESS
	google.answers = map[gmproto.ActionType]func([]byte) proto.Message{
		gmproto.ActionType_SEND_MESSAGE: func(b []byte) proto.Message {
			var req gmproto.SendMessageRequest
			_ = proto.Unmarshal(b, &req)
			mu.Lock()
			defer mu.Unlock()
			sent = append(sent, &req)
			return &gmproto.SendMessageResponse{Status: status}
		},
		gmproto.ActionType_GET_CONVERSATION: func(b []byte) proto.Message {
			var req gmproto.GetConversationRequest
			_ = proto.Unmarshal(b, &req)
			if req.GetConversationID() != "20" {
				return &gmproto.GetConversationResponse{}
			}
			return &gmproto.GetConversationResponse{Conversation: &gmproto.Conversation{ConversationID: "20", Type: gmproto.ConversationType_SMS, DefaultOutgoingID: "1"}}
		},
	}
	c := connected(t, google)
	c.OnEvent(func(engine.Event) bool { return true })
	c.mu.Lock()
	cn := c.conn
	c.mu.Unlock()
	c.dispatch(cn, directRCS())
	req := engine.SendRequest{ID: engine.WireID("snd_0123456789abcdef"), Chat: cid(t, "11"), Text: "hello there", ReplyTo: "m0"}
	out, err := c.Send(context.Background(), req)
	if err != nil || out.ID != req.ID || out.Chat != req.Chat || out.Timestamp.IsZero() {
		t.Fatalf("Send = %+v, %v", out, err)
	}
	mu.Lock()
	got := sent[0]
	mu.Unlock()
	if got.GetConversationID() != "11" || got.GetTmpID() != "tmp_112632673232" || got.GetMessagePayload().GetTmpID() != req.ID || got.GetMessagePayload().GetMessageInfo()[0].GetMessageContent().GetContent() != "hello there" || got.GetReply().GetMessageID() != "m0" {
		t.Fatalf("on the wire: %v", got)
	}
	mu.Lock()
	status = gmproto.SendMessageResponse_FAILURE_4
	mu.Unlock()
	if _, err := c.Send(context.Background(), engine.SendRequest{ID: engine.WireID("snd_ffffffffffffffff"), Chat: cid(t, "20"), Text: "x"}); engine.RejectionCode(err) != "failure_4" {
		t.Fatalf("Send to a fetched conversation = %v", err)
	}
	if _, err := c.Send(context.Background(), engine.SendRequest{ID: engine.WireID("snd_00000000000000a1"), Chat: cid(t, "404"), Text: "x"}); !errors.Is(err, engine.ErrRecipientUnavailable) {
		t.Fatalf("Send to a missing conversation = %v", err)
	}
}

func TestFetchMediaThroughLibgm(t *testing.T) {
	google := newFakeGoogle()
	payload := bytes.Repeat([]byte("attachment-bytes "), 5000)
	helper, err := crypto.NewAESGCMHelper(mediaKey)
	if err != nil {
		t.Fatal(err)
	}
	google.media, err = helper.EncryptData(payload)
	if err != nil {
		t.Fatal(err)
	}
	m, _ := engine.NewMedia("media-1", mediaKey, "image/png", int64(len(payload)), engine.MediaImage)
	offline, _ := storedClient(t, google)
	rc, err := offline.FetchMedia(context.Background(), m)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("offline download = %d bytes, %v", len(data), err)
	}
	c := connected(t, google)
	rc, err = c.FetchMedia(context.Background(), m)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	if data, err := io.ReadAll(rc); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("download = %d bytes, %v", len(data), err)
	}
}

func TestLogoutThroughLibgm(t *testing.T) {
	for _, tt := range []struct {
		code   int
		wiped  bool
		failed bool
	}{
		{code: http.StatusOK, wiped: true},
		{code: http.StatusUnauthorized, wiped: true},
		{code: http.StatusBadRequest, failed: true},
	} {
		google := newFakeGoogle()
		google.revokeHTTP = tt.code
		c, _ := storedClient(t, google)
		changed := 0
		c.OnEvent(func(ev engine.Event) bool {
			if ev == (engine.SessionChanged{}) {
				changed++
			}
			return true
		})
		err := c.Logout(context.Background())
		if (err != nil) != tt.failed || c.Paired() == tt.wiped || (changed == 1) != tt.wiped {
			t.Fatalf("HTTP %d: Logout = %v, paired %v, %d session changes", tt.code, err, c.Paired(), changed)
		}
	}
}

func TestRefusedConversationIsFetchedOnTheNextConnection(t *testing.T) {
	google := newFakeGoogle()
	asked, opened := make(chan string, 4), make(chan struct{})
	google.answers = map[gmproto.ActionType]func([]byte) proto.Message{
		gmproto.ActionType_GET_CONVERSATION: func(b []byte) proto.Message {
			var req gmproto.GetConversationRequest
			_ = proto.Unmarshal(b, &req)
			asked <- req.GetConversationID()
			<-opened
			return &gmproto.GetConversationResponse{Conversation: directRCS()}
		},
	}
	c := connected(t, google)
	var mu sync.Mutex
	accept := false
	var got []engine.Conversation
	c.OnEvent(func(ev engine.Event) bool {
		conv, ok := ev.(engine.Conversation)
		if !ok {
			return true
		}
		mu.Lock()
		defer mu.Unlock()
		if accept {
			got = append(got, conv)
		}
		return accept
	})
	c.mu.Lock()
	cn := c.conn
	c.mu.Unlock()
	c.dispatch(cn, directRCS())
	if c.stale.len() != 1 {
		t.Fatal("a refused conversation was not remembered")
	}
	mu.Lock()
	accept = true
	mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.Connect(ctx, 2) }()
	stream := <-google.streams
	_, err := stream.Write([]byte("[["))
	close(opened)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("Connect: %v", err)
	}
	select {
	case id := <-asked:
		if id != "11" {
			t.Fatalf("fetched conversation %q", id)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the refused conversation was not fetched")
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n == 1 && c.stale.len() == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("delivered %d conversations, %d still stale", n, c.stale.len())
		}
		time.Sleep(time.Millisecond)
	}
	if got[0].Chat != cid(t, "11") {
		t.Fatalf("delivered %+v", got[0])
	}
}

func TestDetachWipesAtOnceAndUnpairsLater(t *testing.T) {
	for _, tt := range []struct {
		code   int
		failed bool
	}{
		{code: http.StatusOK},
		{code: http.StatusUnauthorized},
		{code: http.StatusBadRequest, failed: true},
	} {
		google := newFakeGoogle()
		google.revokeHTTP = tt.code
		c, _ := storedClient(t, google)
		changed := 0
		c.OnEvent(func(ev engine.Event) bool {
			if ev == (engine.SessionChanged{}) {
				changed++
			}
			return true
		})
		unpair := c.Detach()
		if blob, _ := c.Session(); c.Paired() || blob != nil || changed != 1 {
			t.Fatalf("HTTP %d: after Detach paired %v, session %d bytes, %d session changes", tt.code, c.Paired(), len(blob), changed)
		}
		for range 2 {
			if err := unpair(context.Background()); (err != nil) != tt.failed {
				t.Fatalf("HTTP %d: unpair = %v", tt.code, err)
			}
		}
		if changed != 1 {
			t.Fatalf("HTTP %d: %d session changes", tt.code, changed)
		}
	}
	c, _ := storedClient(t, newFakeGoogle())
	c.Wipe()
	if err := c.Detach()(context.Background()); err != nil {
		t.Fatalf("unpair without a session = %v", err)
	}
}

func TestFetchMediaClassifiesGoneAndCorruptAttachments(t *testing.T) {
	google := newFakeGoogle()
	m, _ := engine.NewMedia("media-1", mediaKey, "image/png", 10, engine.MediaImage)
	offline, _ := storedClient(t, google)
	for _, code := range []int{http.StatusNotFound, http.StatusGone} {
		google.mu.Lock()
		google.mediaHTTP = code
		google.mu.Unlock()
		if _, err := offline.FetchMedia(context.Background(), m); !errors.Is(err, ErrMediaGone) {
			t.Fatalf("http %d = %v", code, err)
		}
	}
	google.mu.Lock()
	google.mediaHTTP = http.StatusInternalServerError
	google.mu.Unlock()
	if _, err := offline.FetchMedia(context.Background(), m); err == nil || errors.Is(err, ErrMediaGone) {
		t.Fatalf("http 500 = %v", err)
	}
	other, err := crypto.NewAESGCMHelper(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	google.mu.Lock()
	google.mediaHTTP = 0
	google.media, err = other.EncryptData([]byte("not for this key"))
	google.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	rc, err := offline.FetchMedia(context.Background(), m)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	if _, err := io.ReadAll(rc); !MediaCorrupt(err) {
		t.Fatalf("read with the wrong key = %v", err)
	}
	if MediaCorrupt(nil) || MediaCorrupt(io.ErrUnexpectedEOF) {
		t.Fatal("MediaCorrupt matched an unrelated error")
	}
}
