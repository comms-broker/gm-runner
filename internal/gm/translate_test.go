package gm

import (
	"bytes"
	"testing"
	"time"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"

	"github.com/comms-broker/gm-runner/internal/engine"
)

const (
	selfNumber  = "+15550100010"
	aliceNumber = "+15550100021"
	bobNumber   = "+15550100022"
)

var mediaKey = bytes.Repeat([]byte{0x42}, 32)

func pid(t *testing.T, raw string) engine.ParticipantID {
	t.Helper()
	p, err := engine.ParticipantFromAddress(raw)
	if err != nil {
		t.Fatalf("ParticipantFromAddress(%q): %v", raw, err)
	}
	return p
}

func cid(t *testing.T, id string) engine.ChatID {
	t.Helper()
	c, err := engine.NewChatID(id)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func participant(key, number string, me, visible bool, name string) *gmproto.Participant {
	return &gmproto.Participant{ID: &gmproto.SmallInfo{Type: gmproto.IdentifierType_PHONE, Number: number, ParticipantID: key}, IsMe: me, IsVisible: visible, FullName: name}
}

func directRCS() *gmproto.Conversation {
	return &gmproto.Conversation{
		ConversationID: "11", Name: "Alice", Type: gmproto.ConversationType_RCS, DefaultOutgoingID: "1",
		Participants: []*gmproto.Participant{participant("1", selfNumber, true, true, ""), participant("5", aliceNumber, false, true, "Alice Example")},
	}
}

func groupMMS() *gmproto.Conversation {
	return &gmproto.Conversation{
		ConversationID: "12", Name: "Team", IsGroupChat: true, Type: gmproto.ConversationType_SMS,
		Participants: []*gmproto.Participant{
			participant("1", selfNumber, true, true, ""),
			participant("5", aliceNumber, false, true, "Alice Example"),
			participant("6", bobNumber, false, true, "Bob Example"),
			participant("9", aliceNumber, false, false, ""),
		},
	}
}

func text(s string) *gmproto.MessageInfo {
	return &gmproto.MessageInfo{Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: s}}}
}

func status(s gmproto.MessageStatusType) *gmproto.MessageStatus {
	return &gmproto.MessageStatus{Status: s}
}

var ts = time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)

func TestConvertConversation(t *testing.T) {
	tests := []struct {
		name string
		in   *gmproto.Conversation
		want engine.Conversation
	}{
		{
			name: "direct RCS with self participant",
			in:   directRCS(),
			want: engine.Conversation{Chat: cid(t, "11"), Name: "Alice Example", Protocol: engine.ProtocolRCS, Participants: []engine.Participant{
				{ID: pid(t, selfNumber), Key: "1", Self: true},
				{ID: pid(t, aliceNumber), Key: "5", Name: "Alice Example"},
			}},
		},
		{
			name: "group without invisible duplicates",
			in:   groupMMS(),
			want: engine.Conversation{Chat: cid(t, "12"), Name: "Team", Group: true, Protocol: engine.ProtocolSMS, Participants: []engine.Participant{
				{ID: pid(t, selfNumber), Key: "1", Self: true},
				{ID: pid(t, aliceNumber), Key: "5", Name: "Alice Example"},
				{ID: pid(t, bobNumber), Key: "6", Name: "Bob Example"},
			}},
		},
		{
			name: "without phone numbers",
			in: &gmproto.Conversation{ConversationID: "13", Type: gmproto.ConversationType_SMS, Participants: []*gmproto.Participant{
				participant("1", "", true, true, ""),
				{ID: &gmproto.SmallInfo{Type: gmproto.IdentifierType_ALPHA_SHORT_WITH_COUNTRY, Number: "MyBank", ParticipantID: "7"}, IsVisible: true, FirstName: "MyBank"},
			}},
			want: engine.Conversation{Chat: cid(t, "13"), Name: "MyBank", Protocol: engine.ProtocolSMS, Participants: []engine.Participant{
				{Key: "1", Self: true},
				{ID: pid(t, "mybank"), Key: "7", Name: "MyBank"},
			}},
		},
		{
			name: "unknown sender and email address",
			in: &gmproto.Conversation{ConversationID: "14", IsGroupChat: true, Name: "Mixed", Participants: []*gmproto.Participant{
				{ID: &gmproto.SmallInfo{Number: unknownSenderNumber, ParticipantID: "2"}, IsVisible: true},
				{ID: &gmproto.SmallInfo{Type: gmproto.IdentifierType_EMAIL, Number: "Carol@Example.com", ParticipantID: "3"}, IsVisible: true},
			}},
			want: engine.Conversation{Chat: cid(t, "14"), Name: "Mixed", Group: true, Participants: []engine.Participant{
				{Key: "2"},
				{ID: pid(t, "carol@example.com"), Key: "3"},
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := convertConversation(tt.in)
			if !ok {
				t.Fatal("not converted")
			}
			if !equalConversation(got, tt.want) {
				t.Fatalf("got  %+v\nwant %+v", got, tt.want)
			}
		})
	}
	if _, ok := convertConversation(&gmproto.Conversation{ConversationID: "bad id"}); ok {
		t.Fatal("an invalid conversation id converted")
	}
}

func equalConversation(a, b engine.Conversation) bool {
	if a.Chat != b.Chat || a.Name != b.Name || a.Group != b.Group || a.Protocol != b.Protocol || len(a.Participants) != len(b.Participants) {
		return false
	}
	for i := range a.Participants {
		if a.Participants[i] != b.Participants[i] {
			return false
		}
	}
	return true
}

func TestSelfNumbers(t *testing.T) {
	if got := selfNumbersFromConversation(directRCS()); len(got) != 1 || got[0] != selfNumber {
		t.Fatalf("selfNumbersFromConversation = %v", got)
	}
	if got := selfNumbersFromConversation(&gmproto.Conversation{Participants: []*gmproto.Participant{participant("1", "", true, true, "")}}); len(got) != 0 {
		t.Fatalf("a self participant without a number produced %v", got)
	}
	settings := &gmproto.Settings{SIMCards: []*gmproto.SIMCard{
		{SIMData: &gmproto.SIMData{InternationalPhoneNumber: "+1 555-010-0010", FormattedPhoneNumber: "(555) 010-0010"}},
		{SIMData: &gmproto.SIMData{FormattedPhoneNumber: "+1 555 010 0011"}},
		{SIMData: &gmproto.SIMData{FormattedPhoneNumber: "(555) 010-0012"}},
		{SIMData: nil},
	}}
	got, complete := selfNumbersFromSettings(settings)
	if len(got) != 2 || got[0] != selfNumber || got[1] != "+15550100011" || complete {
		t.Fatalf("selfNumbersFromSettings = %v, %v", got, complete)
	}
	got, complete = selfNumbersFromSettings(&gmproto.Settings{SIMCards: settings.SIMCards[:2]})
	if len(got) != 2 || !complete {
		t.Fatalf("two numbered SIMs = %v, complete %v", got, complete)
	}
	if got, complete = selfNumbersFromSettings(&gmproto.Settings{}); len(got) != 0 || complete {
		t.Fatalf("no SIM data = %v, complete %v", got, complete)
	}
}

type msgCase struct {
	name string
	msg  *gmproto.Message
	conv *gmproto.Conversation
	prev seenMessage
	old  bool
	want func(t *testing.T, ev engine.Event, fp string)
	skip bool
}

func TestConvertMessage(t *testing.T) {
	smsConv := &gmproto.Conversation{ConversationID: "20", Type: gmproto.ConversationType_SMS, Participants: []*gmproto.Participant{participant("1", selfNumber, true, true, ""), participant("3", bobNumber, false, true, "Bob")}}
	base := func(convID, key string, st gmproto.MessageStatusType, infos ...*gmproto.MessageInfo) *gmproto.Message {
		return &gmproto.Message{MessageID: "m1", ConversationID: convID, ParticipantID: key, MessageStatus: status(st), Timestamp: ts.UnixMicro(), MessageInfo: infos}
	}
	mms := base("12", "6", gmproto.MessageStatusType_INCOMING_COMPLETE, text("look"), &gmproto.MessageInfo{ActionMessageID: strp("a1"), Data: &gmproto.MessageInfo_MediaContent{MediaContent: &gmproto.MediaContent{
		Format: gmproto.MediaFormats_IMAGE_JPEG, MediaID: "media-77", MediaName: "photo.jpg", Size: 2048, DecryptionKey: mediaKey,
	}}})
	mms.Type = 2
	outgoingEcho := base("11", "1", gmproto.MessageStatusType_OUTGOING_COMPLETE, text("on my way"))
	outgoingEcho.TmpID = "0f9e4a5e-0000-4000-8000-000000000001"
	outgoingEcho.Type = 4
	reply := base("11", "5", gmproto.MessageStatusType_INCOMING_COMPLETE, text("ok"))
	reply.ReplyMessage = &gmproto.ReplyMessage{MessageID: "m0"}
	smsText := base("20", "3", gmproto.MessageStatusType_INCOMING_COMPLETE, text("parcel"))
	smsText.Type = 1
	firstFP := func() string {
		_, seen, _ := convertMessage(base("11", "5", gmproto.MessageStatusType_INCOMING_COMPLETE, text("hello")), directRCS(), false, seenMessage{})
		return seen.fp
	}()
	withReaction := base("11", "5", gmproto.MessageStatusType_INCOMING_COMPLETE, text("hello"))
	withReaction.Reactions = []*gmproto.ReactionEntry{{Data: &gmproto.ReactionData{Type: gmproto.EmojiType_LOVE}, ParticipantIDs: []string{"1"}}}
	thumb := base("11", "5", gmproto.MessageStatusType_INCOMING_COMPLETE, &gmproto.MessageInfo{Data: &gmproto.MessageInfo_MediaContent{MediaContent: &gmproto.MediaContent{
		MimeType: "video/mp4", ThumbnailMediaID: "thumb-1", ThumbnailDecryptionKey: mediaKey, Size: 99,
	}}})
	pending := base("12", "5", gmproto.MessageStatusType_INCOMING_YET_TO_MANUAL_DOWNLOAD, &gmproto.MessageInfo{ActionMessageID: strp("a9"), Data: &gmproto.MessageInfo_MediaContent{MediaContent: &gmproto.MediaContent{Format: gmproto.MediaFormats_AUDIO_AMR, MediaName: "voice.amr"}}})
	resolvedBySender := base("99", "42", gmproto.MessageStatusType_INCOMING_COMPLETE, text("new chat"))
	resolvedBySender.SenderParticipant = participant("42", aliceNumber, false, true, "")
	location := base("11", "5", gmproto.MessageStatusType_INCOMING_COMPLETE, &gmproto.MessageInfo{Data: &gmproto.MessageInfo_LocationContent{LocationContent: &gmproto.LocationContent{MessageContent: &gmproto.MessageContent{Content: "Main St"}}}})
	location.Subject = strp("Meet here")

	tests := []msgCase{
		{name: "SMS text", msg: smsText, conv: smsConv, want: func(t *testing.T, ev engine.Event, fp string) {
			m := ev.(engine.Message)
			if m.Chat != cid(t, "20") || m.ID != "m1" || m.Sender != pid(t, bobNumber) || m.SenderKey != "3" || m.FromMe || m.Protocol != engine.ProtocolSMS || m.Text != "parcel" || !m.Timestamp.Equal(ts) || m.Fingerprint != fp || fp == "" {
				t.Fatalf("SMS = %+v", m)
			}
		}},
		{name: "RCS text with reply", msg: reply, conv: directRCS(), want: func(t *testing.T, ev engine.Event, _ string) {
			m := ev.(engine.Message)
			if m.Protocol != engine.ProtocolRCS || m.ReplyTo != "m0" || m.Sender != pid(t, aliceNumber) || m.Redelivered {
				t.Fatalf("RCS = %+v", m)
			}
		}},
		{name: "MMS with attachment in a group", msg: mms, conv: groupMMS(), want: func(t *testing.T, ev engine.Event, _ string) {
			m := ev.(engine.Message)
			if m.Protocol != engine.ProtocolMMS || m.Sender != pid(t, bobNumber) || m.Text != "look" || len(m.Attachments) != 1 {
				t.Fatalf("MMS = %+v", m)
			}
			a := m.Attachments[0]
			if a.Pending() || a.Kind != engine.MediaImage || a.MimeType != "image/jpeg" || a.Size != 2048 || a.Name != "photo.jpg" {
				t.Fatalf("attachment = %+v", a)
			}
			if a.Media.ID() != "media-77" || !bytes.Equal(a.Media.Key(), mediaKey) || a.Media.Size() != 2048 {
				t.Fatal("descriptor does not carry the media id and key")
			}
		}},
		{name: "group sender through an invisible alias", msg: base("12", "9", gmproto.MessageStatusType_INCOMING_COMPLETE, text("hi")), conv: groupMMS(), want: func(t *testing.T, ev engine.Event, _ string) {
			if m := ev.(engine.Message); m.SenderKey != "9" || m.Sender != pid(t, aliceNumber) {
				t.Fatalf("invisible alias = %+v", m)
			}
		}},
		{name: "outgoing message echoed from the phone", msg: outgoingEcho, conv: directRCS(), want: func(t *testing.T, ev engine.Event, _ string) {
			m := ev.(engine.Message)
			if !m.FromMe || m.SendID != "0f9e4a5e-0000-4000-8000-000000000001" || m.Sender != pid(t, selfNumber) || m.Protocol != engine.ProtocolRCS {
				t.Fatalf("echo = %+v", m)
			}
		}},
		{name: "edit", msg: base("11", "5", gmproto.MessageStatusType_INCOMING_COMPLETE, text("hello, edited")), conv: directRCS(), prev: seenMessage{fp: firstFP}, want: func(t *testing.T, ev engine.Event, fp string) {
			e := ev.(engine.Edit)
			if e.ID != "m1" || e.Text != "hello, edited" || e.Fingerprint == firstFP || e.Fingerprint != fp || e.Sender != pid(t, aliceNumber) {
				t.Fatalf("edit = %+v", e)
			}
		}},
		{name: "deletion", msg: base("11", "5", gmproto.MessageStatusType_MESSAGE_DELETED), conv: directRCS(), want: func(t *testing.T, ev engine.Event, fp string) {
			r := ev.(engine.Revoke)
			if r.ID != "m1" || r.Chat != cid(t, "11") || r.Sender != pid(t, aliceNumber) || r.FromMe || fp != "" {
				t.Fatalf("revoke = %+v", r)
			}
		}},
		{name: "deletion of an own message", msg: base("11", "1", gmproto.MessageStatusType_MESSAGE_DELETED), conv: directRCS(), want: func(t *testing.T, ev engine.Event, _ string) {
			if r := ev.(engine.Revoke); !r.FromMe {
				t.Fatalf("own revoke = %+v", r)
			}
		}},
		{name: "reaction only", msg: withReaction, conv: directRCS(), prev: seenMessage{fp: firstFP}, skip: true},
		{name: "status update only", msg: base("11", "5", gmproto.MessageStatusType_INCOMING_DISPLAYED, text("hello")), conv: directRCS(), prev: seenMessage{fp: firstFP}, skip: true},
		{name: "unknown content", msg: base("11", "5", gmproto.MessageStatusType_INCOMING_UNKNOWN_CONTENT_TYPE), conv: directRCS(), want: func(t *testing.T, ev engine.Event, _ string) {
			if m := ev.(engine.Message); !m.Unsupported || m.Text != "" || len(m.Attachments) != 0 {
				t.Fatalf("unknown content = %+v", m)
			}
		}},
		{name: "thumbnail only media", msg: thumb, conv: directRCS(), want: func(t *testing.T, ev engine.Event, _ string) {
			a := ev.(engine.Message).Attachments[0]
			if a.Pending() || a.Media.ID() != "thumb-1" || a.Kind != engine.MediaVideo {
				t.Fatalf("thumbnail = %+v", a)
			}
		}},
		{name: "pending media", msg: pending, conv: groupMMS(), want: func(t *testing.T, ev engine.Event, _ string) {
			a := ev.(engine.Message).Attachments[0]
			if !a.Pending() || a.Kind != engine.MediaAudio || a.MimeType != "audio/amr" || a.Name != "voice.amr" {
				t.Fatalf("pending = %+v", a)
			}
		}},
		{name: "sender participant without cached conversation", msg: resolvedBySender, want: func(t *testing.T, ev engine.Event, _ string) {
			m := ev.(engine.Message)
			if m.Sender != pid(t, aliceNumber) || m.SenderKey != "42" || m.Protocol != engine.ProtocolUnknown {
				t.Fatalf("resolved = %+v", m)
			}
		}},
		{name: "unresolvable sender", msg: base("99", "42", gmproto.MessageStatusType_INCOMING_COMPLETE, text("x")), want: func(t *testing.T, ev engine.Event, _ string) {
			if m := ev.(engine.Message); !m.Sender.IsZero() || m.SenderKey != "42" || m.FromMe {
				t.Fatalf("unresolved = %+v", m)
			}
		}},
		{name: "location with subject", msg: location, conv: directRCS(), want: func(t *testing.T, ev engine.Event, _ string) {
			if m := ev.(engine.Message); m.Text != "Main St" || m.Subject != "Meet here" {
				t.Fatalf("location = %+v", m)
			}
		}},
		{name: "redelivered", msg: base("11", "5", gmproto.MessageStatusType_INCOMING_COMPLETE, text("hello")), conv: directRCS(), old: true, want: func(t *testing.T, ev engine.Event, fp string) {
			if m := ev.(engine.Message); !m.Redelivered || fp != firstFP {
				t.Fatalf("redelivered = %+v", m)
			}
		}},
		{name: "tombstone", msg: base("11", "5", gmproto.MessageStatusType_TOMBSTONE_PROTOCOL_SWITCH_TO_TEXT), conv: directRCS(), skip: true},
		{name: "auto-downloading MMS", msg: base("12", "5", gmproto.MessageStatusType_INCOMING_AUTO_DOWNLOADING), conv: groupMMS(), skip: true},
		{name: "draft", msg: base("11", "1", gmproto.MessageStatusType_OUTGOING_DRAFT, text("x")), conv: directRCS(), skip: true},
		{name: "invalid conversation id", msg: base("", "5", gmproto.MessageStatusType_INCOMING_COMPLETE, text("x")), skip: true},
		{name: "missing message id", msg: &gmproto.Message{ConversationID: "11", MessageStatus: status(gmproto.MessageStatusType_INCOMING_COMPLETE)}, skip: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ev, seen, ok := convertMessage(tt.msg, tt.conv, tt.old, tt.prev)
			if tt.skip {
				if ok || ev != nil {
					t.Fatalf("expected no event, got %+v", ev)
				}
				return
			}
			if !ok {
				t.Fatal("no event")
			}
			tt.want(t, ev, seen.fp)
		})
	}
}

func strp(s string) *string { return &s }

func TestFingerprintChangesWhenMediaArrives(t *testing.T) {
	pendingMsg := &gmproto.Message{MessageID: "m", ConversationID: "1", MessageStatus: status(gmproto.MessageStatusType_INCOMING_COMPLETE), MessageInfo: []*gmproto.MessageInfo{
		{ActionMessageID: strp("a"), Data: &gmproto.MessageInfo_MediaContent{MediaContent: &gmproto.MediaContent{MimeType: "image/png"}}},
	}}
	_, seen1, _ := convertMessage(pendingMsg, nil, false, seenMessage{})
	ready := &gmproto.Message{MessageID: "m", ConversationID: "1", MessageStatus: status(gmproto.MessageStatusType_INCOMING_COMPLETE), MessageInfo: []*gmproto.MessageInfo{
		{ActionMessageID: strp("a"), Data: &gmproto.MessageInfo_MediaContent{MediaContent: &gmproto.MediaContent{MimeType: "image/png", MediaID: "x", DecryptionKey: mediaKey}}},
	}}
	ev, seen2, ok := convertMessage(ready, nil, false, seen1)
	if !ok || seen1.fp == seen2.fp {
		t.Fatal("media becoming available did not change the fingerprint")
	}
	if e := ev.(engine.Edit); e.Attachments[0].Pending() {
		t.Fatal("the edit still reports pending media")
	}
}

func TestMediaChangesThatAreNotEdits(t *testing.T) {
	media := func(st gmproto.MessageStatusType, key, id string) *gmproto.Message {
		return &gmproto.Message{MessageID: "m", ConversationID: "11", ParticipantID: key, MessageStatus: status(st), MessageInfo: []*gmproto.MessageInfo{
			text("look"),
			{ActionMessageID: strp("a"), Data: &gmproto.MessageInfo_MediaContent{MediaContent: &gmproto.MediaContent{MimeType: "image/png", MediaID: id, DecryptionKey: mediaKey, Size: 10}}},
		}}
	}
	t.Run("an outgoing message gets a new media id", func(t *testing.T) {
		_, first, ok := convertMessage(media(gmproto.MessageStatusType_OUTGOING_SENDING, "1", "up-1"), directRCS(), false, seenMessage{})
		if !ok {
			t.Fatal("no first sighting")
		}
		if ev, _, ok := convertMessage(media(gmproto.MessageStatusType_OUTGOING_COMPLETE, "1", "up-2"), directRCS(), false, first); ok {
			t.Fatalf("a new media id on an outgoing message produced %+v", ev)
		}
	})
	t.Run("an incoming message gets a new media id", func(t *testing.T) {
		_, first, _ := convertMessage(media(gmproto.MessageStatusType_INCOMING_COMPLETE, "5", "in-1"), directRCS(), false, seenMessage{})
		ev, _, ok := convertMessage(media(gmproto.MessageStatusType_INCOMING_COMPLETE, "5", "in-2"), directRCS(), false, first)
		if e, isEdit := ev.(engine.Edit); !ok || !isEdit || e.Attachments[0].Media.ID() != "in-2" {
			t.Fatalf("a replaced incoming attachment = %+v", ev)
		}
	})
	t.Run("available media is never replaced by an unavailable update", func(t *testing.T) {
		_, first, _ := convertMessage(media(gmproto.MessageStatusType_INCOMING_COMPLETE, "5", "in-1"), directRCS(), false, seenMessage{})
		ev, kept, ok := convertMessage(media(gmproto.MessageStatusType_INCOMING_COMPLETE, "5", ""), directRCS(), false, first)
		if ok {
			t.Fatalf("an unavailable update produced %+v", ev)
		}
		if len(kept.media) != 1 || kept.media[0].ID() != "in-1" {
			t.Fatal("the remembered descriptor was lost")
		}
		withText := media(gmproto.MessageStatusType_INCOMING_COMPLETE, "5", "")
		withText.MessageInfo[0] = text("look again")
		ev, _, ok = convertMessage(withText, directRCS(), false, kept)
		e, isEdit := ev.(engine.Edit)
		if !ok || !isEdit || e.Attachments[0].Pending() || e.Attachments[0].Media.ID() != "in-1" {
			t.Fatalf("a text edit with unavailable media = %+v", ev)
		}
	})
}

func TestMediaMime(t *testing.T) {
	for _, tt := range []struct {
		in   *gmproto.MediaContent
		want string
	}{
		{&gmproto.MediaContent{MimeType: "image/webp", Format: gmproto.MediaFormats_IMAGE_PNG}, "image/webp"},
		{&gmproto.MediaContent{Format: gmproto.MediaFormats_APP_PDF}, "application/pdf"},
		{&gmproto.MediaContent{Format: gmproto.MediaFormats_IMAGE_UNSPECIFIED}, "image/*"},
		{&gmproto.MediaContent{Format: gmproto.MediaFormats_VIDEO_UNSPECIFIED}, "video/*"},
		{&gmproto.MediaContent{Format: gmproto.MediaFormats_AUDIO_UNSPECIFIED}, "audio/*"},
		{&gmproto.MediaContent{}, ""},
	} {
		if got := mediaMime(tt.in); got != tt.want {
			t.Fatalf("mediaMime(%v) = %q, want %q", tt.in.GetFormat(), got, tt.want)
		}
	}
	bare := &gmproto.Message{MessageInfo: []*gmproto.MessageInfo{{ActionMessageID: strp("z"), Data: &gmproto.MessageInfo_MediaContent{MediaContent: &gmproto.MediaContent{}}}}}
	atts, refs := attachments(bare, false, nil)
	if len(atts) != 1 || !atts[0].Pending() || atts[0].Kind != engine.MediaFile || refs[0] != "pending:z" {
		t.Fatalf("bare attachment = %+v %q", atts, refs)
	}
}
