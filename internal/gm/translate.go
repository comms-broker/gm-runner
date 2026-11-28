package gm

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"

	"github.com/comms-broker/gm-runner/internal/engine"
)

const unknownSenderNumber = "UNKNOWN_SENDER!"

type messageClass uint8

const (
	classSkip messageClass = iota
	classMessage
	classRevoke
)

func classify(status gmproto.MessageStatusType) messageClass {
	switch {
	case status == gmproto.MessageStatusType_MESSAGE_DELETED:
		return classRevoke
	case status == gmproto.MessageStatusType_OUTGOING_DRAFT,
		status == gmproto.MessageStatusType_INCOMING_AUTO_DOWNLOADING,
		status == gmproto.MessageStatusType_INCOMING_RETRYING_AUTO_DOWNLOAD,
		status == gmproto.MessageStatusType_OUTGOING_DELETED,
		status == gmproto.MessageStatusType_INCOMING_DELETED:
		return classSkip
	case status >= 200 && status < 300:
		return classSkip
	}
	return classMessage
}

func outgoing(status gmproto.MessageStatusType) bool { return status >= 1 && status < 100 }

func incoming(status gmproto.MessageStatusType) bool { return status >= 100 && status < 200 }

func participantID(info *gmproto.SmallInfo) engine.ParticipantID {
	number := strings.TrimSpace(info.GetNumber())
	if number == "" || number == unknownSenderNumber {
		return engine.ParticipantID{}
	}
	id, err := engine.ParticipantFromAddress(number)
	if err != nil {
		return engine.ParticipantID{}
	}
	return id
}

func conversationProtocol(t gmproto.ConversationType) engine.Protocol {
	switch t {
	case gmproto.ConversationType_RCS:
		return engine.ProtocolRCS
	case gmproto.ConversationType_SMS:
		return engine.ProtocolSMS
	}
	return engine.ProtocolUnknown
}

func convertConversation(c *gmproto.Conversation) (engine.Conversation, bool) {
	chat, err := engine.NewChatID(c.GetConversationID())
	if err != nil {
		return engine.Conversation{}, false
	}
	out := engine.Conversation{Chat: chat, Group: c.GetIsGroupChat(), Protocol: conversationProtocol(c.GetType())}
	if out.Group {
		out.Name = c.GetName()
	}
	for _, p := range c.GetParticipants() {
		if !p.GetIsMe() && !p.GetIsVisible() {
			continue
		}
		name := p.GetFullName()
		if name == "" {
			name = p.GetFirstName()
		}
		out.Participants = append(out.Participants, engine.Participant{
			ID: participantID(p.GetID()), Key: p.GetID().GetParticipantID(), Name: name, Self: p.GetIsMe(),
		})
		if !out.Group && !p.GetIsMe() && out.Name == "" {
			out.Name = name
		}
	}
	return out, true
}

func selfNumbersFromConversation(c *gmproto.Conversation) []string {
	var out []string
	for _, p := range c.GetParticipants() {
		if !p.GetIsMe() {
			continue
		}
		if phone, ok := participantID(p.GetID()).Phone(); ok {
			out = append(out, phone)
		}
	}
	return out
}

func selfNumbersFromSettings(s *gmproto.Settings) (numbers []string, complete bool) {
	sims := s.GetSIMCards()
	for _, sim := range sims {
		for _, raw := range []string{sim.GetSIMData().GetInternationalPhoneNumber(), sim.GetSIMData().GetFormattedPhoneNumber()} {
			if e164, ok := engine.NormalizeE164(raw); ok {
				numbers = append(numbers, e164)
				break
			}
		}
	}
	return numbers, len(sims) > 0 && len(numbers) == len(sims)
}

type senderInfo struct {
	id   engine.ParticipantID
	self bool
}

func senderFromConversation(conv *gmproto.Conversation, key string) (senderInfo, bool) {
	if key == "" {
		return senderInfo{}, false
	}
	for _, p := range conv.GetParticipants() {
		if p.GetID().GetParticipantID() == key {
			return senderInfo{id: participantID(p.GetID()), self: p.GetIsMe()}, true
		}
	}
	return senderInfo{}, false
}

func messageProtocol(t int64, conv *gmproto.Conversation) engine.Protocol {
	switch t {
	case 1:
		return engine.ProtocolSMS
	case 2, 3:
		return engine.ProtocolMMS
	}
	if p := conversationProtocol(conv.GetType()); p != engine.ProtocolUnknown {
		return p
	}
	if t != 0 {
		return engine.ProtocolRCS
	}
	return engine.ProtocolUnknown
}

func messageText(m *gmproto.Message) string {
	var parts []string
	for _, info := range m.GetMessageInfo() {
		switch data := info.GetData().(type) {
		case *gmproto.MessageInfo_MessageContent:
			parts = append(parts, data.MessageContent.GetContent())
		case *gmproto.MessageInfo_LocationContent:
			parts = append(parts, data.LocationContent.GetMessageContent().GetContent())
		}
	}
	return strings.Join(parts, "\n")
}

func mediaMime(c *gmproto.MediaContent) string {
	if c.GetMimeType() != "" {
		return c.GetMimeType()
	}
	if mt, ok := libgm.FormatToMediaType[c.GetFormat()]; ok && mt.Format != "" {
		return mt.Format
	}
	switch c.GetFormat() {
	case gmproto.MediaFormats_IMAGE_UNSPECIFIED:
		return "image/*"
	case gmproto.MediaFormats_VIDEO_UNSPECIFIED:
		return "video/*"
	case gmproto.MediaFormats_AUDIO_UNSPECIFIED:
		return "audio/*"
	}
	return ""
}

type seenMessage struct {
	fp    string
	media []engine.Media
}

func convertAttachment(c *gmproto.MediaContent) engine.Attachment {
	mime := mediaMime(c)
	a := engine.Attachment{Kind: engine.MediaKindFromMime(mime), MimeType: mime, Size: c.GetSize(), Name: c.GetMediaName()}
	if a.Kind == engine.MediaUnknown {
		a.Kind = engine.MediaFile
	}
	id, key := c.GetMediaID(), c.GetDecryptionKey()
	if id == "" {
		id, key = c.GetThumbnailMediaID(), c.GetThumbnailDecryptionKey()
	}
	if m, err := engine.NewMedia(id, key, mime, max(c.GetSize(), 0), a.Kind); err == nil {
		a.Media = m
	}
	return a
}

func attachments(m *gmproto.Message, fromMe bool, prev []engine.Media) ([]engine.Attachment, []string) {
	var out []engine.Attachment
	var refs []string
	for _, info := range m.GetMessageInfo() {
		data, ok := info.GetData().(*gmproto.MessageInfo_MediaContent)
		if !ok {
			continue
		}
		a := convertAttachment(data.MediaContent)
		if i := len(out); a.Pending() && i < len(prev) && !prev[i].IsZero() {
			a.Media = prev[i]
		}
		ref := "pending:" + info.GetActionMessageID()
		switch {
		case a.Pending():
		case fromMe:
			ref = "media"
		default:
			ref = "media:" + a.Media.ID()
		}
		out = append(out, a)
		refs = append(refs, ref)
	}
	return out, refs
}

func mediaOf(atts []engine.Attachment) []engine.Media {
	if len(atts) == 0 {
		return nil
	}
	out := make([]engine.Media, len(atts))
	for i, a := range atts {
		out[i] = a.Media
	}
	return out
}

func fingerprint(subject, text string, refs []string) string {
	h := sha256.New()
	for _, part := range append([]string{subject, text}, refs...) {
		h.Write([]byte(part))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil)[:8])
}

func messageKey(chat engine.ChatID, id string) string { return chat.ConversationID() + "\x00" + id }

func convertMessage(m *gmproto.Message, conv *gmproto.Conversation, redelivered bool, prev seenMessage) (engine.Event, seenMessage, bool) {
	class := classify(m.GetMessageStatus().GetStatus())
	chat, err := engine.NewChatID(m.GetConversationID())
	if class == classSkip || err != nil || m.GetMessageID() == "" {
		return nil, seenMessage{}, false
	}
	status := m.GetMessageStatus().GetStatus()
	key := m.GetParticipantID()
	sender, known := senderFromConversation(conv, key)
	if sp := m.GetSenderParticipant(); sp != nil {
		if id := participantID(sp.GetID()); !id.IsZero() {
			sender.id = id
		}
		sender.self = sender.self || sp.GetIsMe()
		if key == "" {
			key = sp.GetID().GetParticipantID()
		}
	}
	fromMe := !incoming(status) && (outgoing(status) || sender.self || (!known && key == "1"))
	ts := time.UnixMicro(m.GetTimestamp()).UTC()
	if class == classRevoke {
		return engine.Revoke{Chat: chat, ID: m.GetMessageID(), Sender: sender.id, SenderKey: key, FromMe: fromMe, Timestamp: ts}, seenMessage{}, true
	}
	text, subject := messageText(m), m.GetSubject()
	atts, refs := attachments(m, fromMe, prev.media)
	fp := fingerprint(subject, text, refs)
	seen := seenMessage{fp: fp, media: mediaOf(atts)}
	switch {
	case prev.fp == fp:
		return nil, seen, false
	case prev.fp != "":
		return engine.Edit{
			Chat: chat, ID: m.GetMessageID(), Sender: sender.id, SenderKey: key, FromMe: fromMe, Timestamp: ts,
			Text: text, Subject: subject, Attachments: atts, Fingerprint: fp,
		}, seen, true
	}
	return engine.Message{
		Chat: chat, ID: m.GetMessageID(), SendID: m.GetTmpID(), Sender: sender.id, SenderKey: key, FromMe: fromMe, Timestamp: ts,
		Protocol: messageProtocol(m.GetType(), conv), Text: text, Subject: subject, ReplyTo: m.GetReplyMessage().GetMessageID(),
		Attachments: atts, Fingerprint: fp, Redelivered: redelivered,
		Unsupported: text == "" && subject == "" && len(atts) == 0,
	}, seen, true
}
