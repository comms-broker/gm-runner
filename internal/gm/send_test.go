package gm

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"

	"github.com/comms-broker/gm-runner/internal/engine"
)

func TestBuildSendRequest(t *testing.T) {
	conv := directRCS()
	conv.SimCard = &gmproto.SIMCard{SIMData: &gmproto.SIMData{SIMPayload: &gmproto.SIMPayload{Two: 2, SIMNumber: 1}}}
	req := engine.SendRequest{ID: "0f9e4a5e-0000-4000-8000-000000000001", Chat: cid(t, "11"), Text: "hello", ReplyTo: "m0"}
	got := buildSendRequest(conv, req)
	if got.ConversationID != "11" || got.TmpID != req.ID || got.MessagePayload.TmpID != req.ID || got.MessagePayload.TmpID2 != req.ID {
		t.Fatalf("ids = %+v", got)
	}
	if got.MessagePayload.ParticipantID != "1" || got.MessagePayload.ConversationID != "11" || got.SIMPayload.GetSIMNumber() != 1 {
		t.Fatalf("routing = %+v", got)
	}
	if len(got.MessagePayload.MessageInfo) != 1 || got.MessagePayload.MessageInfo[0].GetMessageContent().GetContent() != "hello" {
		t.Fatalf("content = %+v", got.MessagePayload.MessageInfo)
	}
	if got.Reply.GetMessageID() != "m0" || got.ForceRCS {
		t.Fatalf("reply = %+v force %v", got.Reply, got.ForceRCS)
	}
	sms := &gmproto.Conversation{ConversationID: "20", Type: gmproto.ConversationType_SMS}
	if r := buildSendRequest(sms, req); r.Reply != nil {
		t.Fatal("a reply reference was sent on SMS")
	}
}

func TestSendable(t *testing.T) {
	for _, tt := range []struct {
		conv *gmproto.Conversation
		want bool
	}{
		{nil, false},
		{&gmproto.Conversation{}, false},
		{directRCS(), true},
		{&gmproto.Conversation{ConversationID: "1", ReadOnly: true}, false},
		{&gmproto.Conversation{ConversationID: "1", Status: gmproto.ConversationStatus_ARCHIVED}, true},
		{&gmproto.Conversation{ConversationID: "1", Status: gmproto.ConversationStatus_DELETED}, false},
		{&gmproto.Conversation{ConversationID: "1", Status: gmproto.ConversationStatus_BLOCKED_FOLDER}, false},
		{&gmproto.Conversation{ConversationID: "1", Status: gmproto.ConversationStatus_SPAM_FOLDER}, false},
		{&gmproto.Conversation{ConversationID: "1", Status: gmproto.ConversationStatus_TRASH_FOLDER}, false},
	} {
		if got := sendable(tt.conv); got != tt.want {
			t.Fatalf("sendable(%v) = %v", tt.conv, got)
		}
	}
}

func TestSendOutcome(t *testing.T) {
	reqErr := events.RequestError{Data: &gmproto.ErrorResponse{Type: 7, Message: "no"}, HTTP: &events.HTTPError{Resp: &http.Response{StatusCode: 403}}}
	for _, tt := range []struct {
		name string
		resp *gmproto.SendMessageResponse
		err  error
		want error
		code string
	}{
		{"success", &gmproto.SendMessageResponse{Status: gmproto.SendMessageResponse_SUCCESS}, nil, nil, ""},
		{"phone rejected", &gmproto.SendMessageResponse{Status: gmproto.SendMessageResponse_FAILURE_4}, nil, engine.ErrRejected, "failure_4"},
		{"no status", &gmproto.SendMessageResponse{}, nil, engine.ErrRejected, "unknown"},
		{"phone silent", nil, fmt.Errorf("%w in 1m", libgm.ErrPhoneNotResponding), engine.ErrOutcomeUnknown, ""},
		{"connection closed", nil, libgm.ErrConnectionClosed, engine.ErrOutcomeUnknown, ""},
		{"deadline", nil, context.DeadlineExceeded, engine.ErrOutcomeUnknown, ""},
		{"cancelled", nil, context.Canceled, engine.ErrOutcomeUnknown, ""},
		{"google error", nil, reqErr, engine.ErrRejected, "google_error_7"},
		{"http error", nil, events.HTTPError{Resp: &http.Response{StatusCode: 400}}, engine.ErrRejected, "http_400"},
		{"network", nil, errors.New("connection reset"), engine.ErrOutcomeUnknown, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := sendOutcome(tt.resp, tt.err)
			if tt.want == nil {
				if err != nil {
					t.Fatalf("sendOutcome = %v", err)
				}
				return
			}
			if !errors.Is(err, tt.want) || engine.RejectionCode(err) != tt.code {
				t.Fatalf("sendOutcome = %v (code %q), want %v %q", err, engine.RejectionCode(err), tt.want, tt.code)
			}
		})
	}
	if err := lookupOutcome(libgm.ErrPhoneNotResponding); !errors.Is(err, engine.ErrNotConnected) {
		t.Fatalf("lookupOutcome(phone) = %v", err)
	}
	if err := lookupOutcome(errors.New("not found")); !errors.Is(err, engine.ErrRecipientUnavailable) {
		t.Fatalf("lookupOutcome(other) = %v", err)
	}
}
