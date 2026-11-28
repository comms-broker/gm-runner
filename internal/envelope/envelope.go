// Package envelope translates the engine's data events into inbox envelopes, without side effects.
package envelope

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const (
	Version          = 1
	MaxDescriptor    = 1503
	editIDSeparator  = "~"
	revokeIDSuffix   = "~revoke"
	attachmentIDJoin = "."
)

var ErrInvalid = errors.New("envelope: event cannot be expressed")

var marshalOptions = proto.MarshalOptions{Deterministic: true}

func Marshal(env *runnerv1.InboxEnvelope) ([]byte, error) {
	return marshalOptions.Marshal(env)
}

func Translate(ev engine.Event) ([]*runnerv1.InboxEnvelope, error) {
	switch ev := ev.(type) {
	case engine.Message:
		return FromMessage(ev)
	case engine.Edit:
		return FromEdit(ev, "")
	case engine.Revoke:
		return single(FromRevoke(ev))
	case engine.Conversation:
		return single(FromConversation(ev))
	}
	return nil, nil
}

func single(env *runnerv1.InboxEnvelope, err error) ([]*runnerv1.InboxEnvelope, error) {
	if err != nil || env == nil {
		return nil, err
	}
	return []*runnerv1.InboxEnvelope{env}, nil
}

func MessageID(m engine.Message) string {
	if m.SendID != "" {
		return m.SendID
	}
	return m.ID
}

func AttachmentID(id string, n int) string {
	if n <= 1 {
		return id
	}
	return id + attachmentIDJoin + strconv.Itoa(n)
}

func EditID(e engine.Edit, revision string) string {
	fp := e.Fingerprint
	if fp == "" {
		sum := sha256.Sum256([]byte(e.Subject + "\x00" + e.Text))
		fp = hex.EncodeToString(sum[:8])
	}
	id := e.ID + editIDSeparator + fp
	if revision != "" {
		id += editIDSeparator + revision
	}
	return id
}

func RevokeID(r engine.Revoke) string { return r.ID + revokeIDSuffix }

func FromMessage(m engine.Message) ([]*runnerv1.InboxEnvelope, error) {
	id := MessageID(m)
	if err := check(m.Chat, m.Sender, id); err != nil {
		return nil, err
	}
	base := func(id string, kind runnerv1.MessageKind) *runnerv1.Message {
		return &runnerv1.Message{
			Chat:      m.Chat.String(),
			Id:        id,
			Sender:    m.Sender.String(),
			FromMe:    m.FromMe,
			Timestamp: timestamp(m.Timestamp),
			Kind:      kind,
			Origin:    runnerv1.MessageOrigin_MESSAGE_ORIGIN_LIVE,
		}
	}
	first := base(id, runnerv1.MessageKind_MESSAGE_KIND_TEXT)
	first.Text = text(m.Subject, m.Text)
	if m.ReplyTo != "" {
		first.Reply = &runnerv1.Reply{Id: clean(m.ReplyTo)}
	}
	switch {
	case len(m.Attachments) > 0:
		first.Kind = runnerv1.MessageKind_MESSAGE_KIND_MEDIA
		first.Media = mediaInfo(m.Attachments[0])
	case m.Unsupported:
		first.Kind = runnerv1.MessageKind_MESSAGE_KIND_OTHER
	}
	out := make([]*runnerv1.InboxEnvelope, 0, max(len(m.Attachments), 1))
	out = append(out, wrapMessage(first))
	for i := 1; i < len(m.Attachments); i++ {
		next := base(AttachmentID(id, i+1), runnerv1.MessageKind_MESSAGE_KIND_MEDIA)
		next.Media = mediaInfo(m.Attachments[i])
		out = append(out, wrapMessage(next))
	}
	return out, nil
}

func FromEdit(e engine.Edit, revision string) ([]*runnerv1.InboxEnvelope, error) {
	if err := check(e.Chat, e.Sender, e.ID); err != nil {
		return nil, err
	}
	id := EditID(e, revision)
	if !utf8.ValidString(id) {
		return nil, ErrInvalid
	}
	row := func(n int) *runnerv1.Message {
		return &runnerv1.Message{
			Chat:      e.Chat.String(),
			Id:        AttachmentID(id, n),
			Sender:    e.Sender.String(),
			FromMe:    e.FromMe,
			Timestamp: timestamp(e.Timestamp),
			Kind:      runnerv1.MessageKind_MESSAGE_KIND_EDIT,
			Target:    target(e.Chat, AttachmentID(e.ID, n), e.FromMe, e.Sender),
			Origin:    runnerv1.MessageOrigin_MESSAGE_ORIGIN_LIVE,
		}
	}
	first := row(1)
	first.Text = text(e.Subject, e.Text)
	if len(e.Attachments) > 0 {
		first.Media = mediaInfo(e.Attachments[0])
	}
	out := make([]*runnerv1.InboxEnvelope, 0, max(len(e.Attachments), 1))
	out = append(out, wrapMessage(first))
	for i := 1; i < len(e.Attachments); i++ {
		next := row(i + 1)
		next.Media = mediaInfo(e.Attachments[i])
		out = append(out, wrapMessage(next))
	}
	return out, nil
}

func FromRevoke(r engine.Revoke) (*runnerv1.InboxEnvelope, error) {
	if err := check(r.Chat, r.Sender, r.ID); err != nil {
		return nil, err
	}
	return wrapMessage(&runnerv1.Message{
		Chat:      r.Chat.String(),
		Id:        RevokeID(r),
		Sender:    r.Sender.String(),
		FromMe:    r.FromMe,
		Timestamp: timestamp(r.Timestamp),
		Kind:      runnerv1.MessageKind_MESSAGE_KIND_REVOKE,
		Target:    target(r.Chat, r.ID, r.FromMe, r.Sender),
		Origin:    runnerv1.MessageOrigin_MESSAGE_ORIGIN_LIVE,
	}), nil
}

func FromConversation(c engine.Conversation) (*runnerv1.InboxEnvelope, error) {
	if c.Chat.IsZero() {
		return nil, ErrInvalid
	}
	if c.Group {
		return &runnerv1.InboxEnvelope{V: Version, Event: &runnerv1.InboxEnvelope_Group{Group: group(c)}}, nil
	}
	other, ok := OtherParticipant(c)
	if !ok || other.ID.IsZero() || other.Name == "" {
		return nil, nil
	}
	return &runnerv1.InboxEnvelope{V: Version, Event: &runnerv1.InboxEnvelope_Contact{Contact: &runnerv1.ContactName{
		User:     other.ID.String(),
		FullName: clean(other.Name),
	}}}, nil
}

func OtherParticipant(c engine.Conversation) (engine.Participant, bool) {
	if c.Group {
		return engine.Participant{}, false
	}
	for _, p := range c.Participants {
		if !p.Self {
			return p, true
		}
	}
	return engine.Participant{}, false
}

func group(c engine.Conversation) *runnerv1.Group {
	g := &runnerv1.Group{
		Chat:    c.Chat.String(),
		Subject: clean(c.Name),
		Origin:  runnerv1.MessageOrigin_MESSAGE_ORIGIN_LIVE,
	}
	seen := make(map[string]struct{}, len(c.Participants))
	for _, p := range c.Participants {
		if p.ID.IsZero() {
			continue
		}
		user := p.ID.String()
		if _, dup := seen[user]; dup {
			continue
		}
		seen[user] = struct{}{}
		g.Members = append(g.Members, &runnerv1.Participant{User: user})
	}
	return g
}

func check(chat engine.ChatID, sender engine.ParticipantID, id string) error {
	if chat.IsZero() || sender.IsZero() || id == "" || !utf8.ValidString(id) {
		return ErrInvalid
	}
	return nil
}

func target(chat engine.ChatID, id string, fromMe bool, sender engine.ParticipantID) *runnerv1.MessageKey {
	return &runnerv1.MessageKey{Chat: chat.String(), Id: id, FromMe: fromMe, Participant: sender.String()}
}

func wrapMessage(m *runnerv1.Message) *runnerv1.InboxEnvelope {
	return &runnerv1.InboxEnvelope{V: Version, Event: &runnerv1.InboxEnvelope_Message{Message: m}}
}

func timestamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func text(subject, body string) string {
	switch {
	case subject == "":
		return clean(body)
	case body == "":
		return clean(subject)
	}
	return clean(subject + "\n" + body)
}

func clean(s string) string { return strings.ToValidUTF8(s, "�") }

func mediaInfo(a engine.Attachment) *runnerv1.MediaInfo {
	info := &runnerv1.MediaInfo{
		Type:          clean(a.MimeType),
		Kind:          mediaKind(a.Kind),
		DeclaredBytes: uint64(max(a.Size, 0)),
	}
	if a.Pending() {
		return info
	}
	if d, err := a.Media.MarshalBinary(); err == nil && len(d) <= MaxDescriptor {
		info.Descriptor_ = d
	}
	return info
}

func mediaKind(k engine.MediaKind) runnerv1.MediaKind {
	switch k {
	case engine.MediaImage:
		return runnerv1.MediaKind_MEDIA_KIND_IMAGE
	case engine.MediaVideo:
		return runnerv1.MediaKind_MEDIA_KIND_VIDEO
	case engine.MediaAudio:
		return runnerv1.MediaKind_MEDIA_KIND_AUDIO
	case engine.MediaFile:
		return runnerv1.MediaKind_MEDIA_KIND_DOCUMENT
	}
	return runnerv1.MediaKind_MEDIA_KIND_UNSPECIFIED
}
