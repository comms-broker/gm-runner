package gm

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"

	"github.com/comms-broker/gm-runner/internal/engine"
)

func sendable(conv *gmproto.Conversation) bool {
	if conv == nil || conv.GetConversationID() == "" || conv.GetReadOnly() {
		return false
	}
	switch conv.GetStatus() {
	case gmproto.ConversationStatus_DELETED, gmproto.ConversationStatus_BLOCKED_FOLDER, gmproto.ConversationStatus_SPAM_FOLDER, gmproto.ConversationStatus_TRASH_FOLDER:
		return false
	}
	return true
}

func buildSendRequest(conv *gmproto.Conversation, req engine.SendRequest) *gmproto.SendMessageRequest {
	convID := conv.GetConversationID()
	out := &gmproto.SendMessageRequest{
		ConversationID: convID,
		MessagePayload: &gmproto.MessagePayload{
			TmpID:          req.ID,
			ConversationID: convID,
			ParticipantID:  conv.GetDefaultOutgoingID(),
			TmpID2:         req.ID,
			MessageInfo: []*gmproto.MessageInfo{{
				Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: req.Text}},
			}},
		},
		SIMPayload: conv.GetSimCard().GetSIMData().GetSIMPayload(),
		TmpID:      req.ID,
	}
	if req.ReplyTo != "" && conv.GetType() == gmproto.ConversationType_RCS {
		out.Reply = &gmproto.ReplyPayload{MessageID: req.ReplyTo}
	}
	return out
}

func sendOutcome(resp *gmproto.SendMessageResponse, err error) error {
	if err == nil {
		if resp.GetStatus() == gmproto.SendMessageResponse_SUCCESS {
			return nil
		}
		return &engine.RejectedError{Code: strings.ToLower(resp.GetStatus().String())}
	}
	var reqErr events.RequestError
	var httpErr events.HTTPError
	switch {
	case errors.Is(err, libgm.ErrPhoneNotResponding), errors.Is(err, libgm.ErrConnectionClosed),
		errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return engine.ErrOutcomeUnknown
	case errors.As(err, &reqErr) && reqErr.Data != nil:
		return &engine.RejectedError{Code: "google_error_" + strconv.Itoa(int(reqErr.Data.GetType()))}
	case errors.As(err, &httpErr) && httpErr.Resp != nil:
		return &engine.RejectedError{Code: "http_" + strconv.Itoa(httpErr.Resp.StatusCode)}
	}
	return engine.ErrOutcomeUnknown
}

func lookupOutcome(err error) error {
	switch {
	case errors.Is(err, libgm.ErrPhoneNotResponding), errors.Is(err, libgm.ErrConnectionClosed),
		errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return engine.ErrNotConnected
	}
	return engine.ErrRecipientUnavailable
}
