package envelope_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/envelope"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

var (
	ts       = time.Date(2026, 11, 28, 12, 30, 45, 123456000, time.UTC)
	mediaKey = bytes.Repeat([]byte{0x5a}, engine.MediaKeySize)
)

func chat(t testing.TB, conv string) engine.ChatID {
	t.Helper()
	c, err := engine.NewChatID(conv)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func phone(t testing.TB, number string) engine.ParticipantID {
	t.Helper()
	p, err := engine.ParticipantFromPhone(number)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func address(t testing.TB, raw string) engine.ParticipantID {
	t.Helper()
	p, err := engine.ParticipantFromAddress(raw)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func media(t testing.TB, id, mime string, size int64, kind engine.MediaKind) engine.Media {
	t.Helper()
	m, err := engine.NewMedia(id, mediaKey, mime, size, kind)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func descriptor(t testing.TB, m engine.Media) []byte {
	t.Helper()
	b, err := m.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func contentHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:8])
}

func msgEnv(m *runnerv1.Message) *runnerv1.InboxEnvelope {
	return &runnerv1.InboxEnvelope{V: 1, Event: &runnerv1.InboxEnvelope_Message{Message: m}}
}

func live() runnerv1.MessageOrigin { return runnerv1.MessageOrigin_MESSAGE_ORIGIN_LIVE }

func assertEnvelopes(t *testing.T, got, want []*runnerv1.InboxEnvelope) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d envelopes, want %d: %v", len(got), len(want), got)
	}
	for i := range want {
		if !proto.Equal(got[i], want[i]) {
			t.Errorf("envelope %d:\n got %v\nwant %v", i, got[i], want[i])
		}
	}
}

func TestMessage(t *testing.T) {
	c := chat(t, "42")
	alice := phone(t, "+15550100001")
	photo := media(t, "media-1", "image/jpeg", 2048, engine.MediaImage)
	clip := media(t, "media-2", "video/mp4", 4096, engine.MediaVideo)
	voice := media(t, "media-3", "audio/ogg", 512, engine.MediaAudio)
	doc := media(t, "media-4", "application/pdf", 9000, engine.MediaFile)

	tests := []struct {
		name string
		in   engine.Message
		want []*runnerv1.InboxEnvelope
	}{
		{
			name: "text",
			in:   engine.Message{Chat: c, ID: "100", Sender: alice, Timestamp: ts, Text: "hello"},
			want: []*runnerv1.InboxEnvelope{msgEnv(&runnerv1.Message{
				Chat: "gm:42", Id: "100", Sender: "gm:+15550100001", Timestamp: timestamppb.New(ts),
				Kind: runnerv1.MessageKind_MESSAGE_KIND_TEXT, Text: "hello", Origin: live(),
			})},
		},
		{
			name: "from me echo lands under the send id",
			in:   engine.Message{Chat: c, ID: "100", SendID: "tmp_123456789012", Sender: alice, FromMe: true, Timestamp: ts, Text: "hi"},
			want: []*runnerv1.InboxEnvelope{msgEnv(&runnerv1.Message{
				Chat: "gm:42", Id: "tmp_123456789012", Sender: "gm:+15550100001", FromMe: true, Timestamp: timestamppb.New(ts),
				Kind: runnerv1.MessageKind_MESSAGE_KIND_TEXT, Text: "hi", Origin: live(),
			})},
		},
		{
			name: "reply",
			in:   engine.Message{Chat: c, ID: "101", Sender: alice, Timestamp: ts, Text: "yes", ReplyTo: "99"},
			want: []*runnerv1.InboxEnvelope{msgEnv(&runnerv1.Message{
				Chat: "gm:42", Id: "101", Sender: "gm:+15550100001", Timestamp: timestamppb.New(ts),
				Kind: runnerv1.MessageKind_MESSAGE_KIND_TEXT, Text: "yes", Reply: &runnerv1.Reply{Id: "99"}, Origin: live(),
			})},
		},
		{
			name: "subject and text",
			in:   engine.Message{Chat: c, ID: "102", Sender: alice, Timestamp: ts, Subject: "Re", Text: "body"},
			want: []*runnerv1.InboxEnvelope{msgEnv(&runnerv1.Message{
				Chat: "gm:42", Id: "102", Sender: "gm:+15550100001", Timestamp: timestamppb.New(ts),
				Kind: runnerv1.MessageKind_MESSAGE_KIND_TEXT, Text: "Re\nbody", Origin: live(),
			})},
		},
		{
			name: "subject only",
			in:   engine.Message{Chat: c, ID: "103", Sender: alice, Timestamp: ts, Subject: "Re"},
			want: []*runnerv1.InboxEnvelope{msgEnv(&runnerv1.Message{
				Chat: "gm:42", Id: "103", Sender: "gm:+15550100001", Timestamp: timestamppb.New(ts),
				Kind: runnerv1.MessageKind_MESSAGE_KIND_TEXT, Text: "Re", Origin: live(),
			})},
		},
		{
			name: "unsupported",
			in:   engine.Message{Chat: c, ID: "104", Sender: alice, Timestamp: ts, Unsupported: true},
			want: []*runnerv1.InboxEnvelope{msgEnv(&runnerv1.Message{
				Chat: "gm:42", Id: "104", Sender: "gm:+15550100001", Timestamp: timestamppb.New(ts),
				Kind: runnerv1.MessageKind_MESSAGE_KIND_OTHER, Origin: live(),
			})},
		},
		{
			name: "zero timestamp is omitted",
			in:   engine.Message{Chat: c, ID: "105", Sender: alice, Text: "t"},
			want: []*runnerv1.InboxEnvelope{msgEnv(&runnerv1.Message{
				Chat: "gm:42", Id: "105", Sender: "gm:+15550100001",
				Kind: runnerv1.MessageKind_MESSAGE_KIND_TEXT, Text: "t", Origin: live(),
			})},
		},
		{
			name: "invalid utf-8 text is repaired",
			in:   engine.Message{Chat: c, ID: "106", Sender: alice, Timestamp: ts, Text: "a\xffb"},
			want: []*runnerv1.InboxEnvelope{msgEnv(&runnerv1.Message{
				Chat: "gm:42", Id: "106", Sender: "gm:+15550100001", Timestamp: timestamppb.New(ts),
				Kind: runnerv1.MessageKind_MESSAGE_KIND_TEXT, Text: "a\uFFFDb", Origin: live(),
			})},
		},
		{
			name: "sender without phone number",
			in:   engine.Message{Chat: c, ID: "107", Sender: address(t, "Bob@Example.org"), Timestamp: ts, Text: "x"},
			want: []*runnerv1.InboxEnvelope{msgEnv(&runnerv1.Message{
				Chat: "gm:42", Id: "107", Sender: "gm:bob@example.org", Timestamp: timestamppb.New(ts),
				Kind: runnerv1.MessageKind_MESSAGE_KIND_TEXT, Text: "x", Origin: live(),
			})},
		},
		{
			name: "one attachment",
			in: engine.Message{Chat: c, ID: "200", Sender: alice, Timestamp: ts, Text: "look", Attachments: []engine.Attachment{
				{Kind: engine.MediaImage, MimeType: "image/jpeg", Size: 2048, Name: "a.jpg", Media: photo},
			}},
			want: []*runnerv1.InboxEnvelope{msgEnv(&runnerv1.Message{
				Chat: "gm:42", Id: "200", Sender: "gm:+15550100001", Timestamp: timestamppb.New(ts),
				Kind: runnerv1.MessageKind_MESSAGE_KIND_MEDIA, Text: "look", Origin: live(),
				Media: &runnerv1.MediaInfo{Type: "image/jpeg", Kind: runnerv1.MediaKind_MEDIA_KIND_IMAGE, DeclaredBytes: 2048, Descriptor_: descriptor(t, photo)},
			})},
		},
		{
			name: "pending attachment has no descriptor",
			in: engine.Message{Chat: c, ID: "201", Sender: alice, Timestamp: ts, Attachments: []engine.Attachment{
				{Kind: engine.MediaFile, MimeType: "application/zip", Size: -5},
			}},
			want: []*runnerv1.InboxEnvelope{msgEnv(&runnerv1.Message{
				Chat: "gm:42", Id: "201", Sender: "gm:+15550100001", Timestamp: timestamppb.New(ts),
				Kind:  runnerv1.MessageKind_MESSAGE_KIND_MEDIA,
				Media: &runnerv1.MediaInfo{Type: "application/zip", Kind: runnerv1.MediaKind_MEDIA_KIND_DOCUMENT}, Origin: live(),
			})},
		},
		{
			name: "unknown media kind",
			in: engine.Message{Chat: c, ID: "202", Sender: alice, Timestamp: ts, Attachments: []engine.Attachment{
				{Kind: engine.MediaUnknown, Size: 1},
			}},
			want: []*runnerv1.InboxEnvelope{msgEnv(&runnerv1.Message{
				Chat: "gm:42", Id: "202", Sender: "gm:+15550100001", Timestamp: timestamppb.New(ts),
				Kind:  runnerv1.MessageKind_MESSAGE_KIND_MEDIA,
				Media: &runnerv1.MediaInfo{Kind: runnerv1.MediaKind_MEDIA_KIND_UNSPECIFIED, DeclaredBytes: 1}, Origin: live(),
			})},
		},
		{
			name: "several attachments split in order",
			in: engine.Message{Chat: c, ID: "300", SendID: "tmp_000000000001", Sender: alice, FromMe: true, Timestamp: ts, Text: "album", ReplyTo: "250", Attachments: []engine.Attachment{
				{Kind: engine.MediaImage, MimeType: "image/jpeg", Size: 2048, Media: photo},
				{Kind: engine.MediaVideo, MimeType: "video/mp4", Size: 4096, Media: clip},
				{Kind: engine.MediaAudio, MimeType: "audio/ogg", Size: 512, Media: voice},
				{Kind: engine.MediaFile, MimeType: "application/pdf", Size: 9000, Media: doc},
			}},
			want: []*runnerv1.InboxEnvelope{
				msgEnv(&runnerv1.Message{
					Chat: "gm:42", Id: "tmp_000000000001", Sender: "gm:+15550100001", FromMe: true, Timestamp: timestamppb.New(ts),
					Kind: runnerv1.MessageKind_MESSAGE_KIND_MEDIA, Text: "album", Reply: &runnerv1.Reply{Id: "250"}, Origin: live(),
					Media: &runnerv1.MediaInfo{Type: "image/jpeg", Kind: runnerv1.MediaKind_MEDIA_KIND_IMAGE, DeclaredBytes: 2048, Descriptor_: descriptor(t, photo)},
				}),
				msgEnv(&runnerv1.Message{
					Chat: "gm:42", Id: "tmp_000000000001.2", Sender: "gm:+15550100001", FromMe: true, Timestamp: timestamppb.New(ts),
					Kind: runnerv1.MessageKind_MESSAGE_KIND_MEDIA, Origin: live(),
					Media: &runnerv1.MediaInfo{Type: "video/mp4", Kind: runnerv1.MediaKind_MEDIA_KIND_VIDEO, DeclaredBytes: 4096, Descriptor_: descriptor(t, clip)},
				}),
				msgEnv(&runnerv1.Message{
					Chat: "gm:42", Id: "tmp_000000000001.3", Sender: "gm:+15550100001", FromMe: true, Timestamp: timestamppb.New(ts),
					Kind: runnerv1.MessageKind_MESSAGE_KIND_MEDIA, Origin: live(),
					Media: &runnerv1.MediaInfo{Type: "audio/ogg", Kind: runnerv1.MediaKind_MEDIA_KIND_AUDIO, DeclaredBytes: 512, Descriptor_: descriptor(t, voice)},
				}),
				msgEnv(&runnerv1.Message{
					Chat: "gm:42", Id: "tmp_000000000001.4", Sender: "gm:+15550100001", FromMe: true, Timestamp: timestamppb.New(ts),
					Kind: runnerv1.MessageKind_MESSAGE_KIND_MEDIA, Origin: live(),
					Media: &runnerv1.MediaInfo{Type: "application/pdf", Kind: runnerv1.MediaKind_MEDIA_KIND_DOCUMENT, DeclaredBytes: 9000, Descriptor_: descriptor(t, doc)},
				}),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := envelope.FromMessage(tt.in)
			if err != nil {
				t.Fatal(err)
			}
			assertEnvelopes(t, got, tt.want)
			viaTranslate, err := envelope.Translate(tt.in)
			if err != nil {
				t.Fatal(err)
			}
			assertEnvelopes(t, viaTranslate, tt.want)
		})
	}
}

func TestDescriptorRoundTrips(t *testing.T) {
	m := media(t, "media-9", "image/png", 77, engine.MediaImage)
	envs, err := envelope.FromMessage(engine.Message{
		Chat: chat(t, "1"), ID: "1", Sender: phone(t, "+15550100001"),
		Attachments: []engine.Attachment{{Kind: engine.MediaImage, MimeType: "image/png", Size: 77, Media: m}},
	})
	if err != nil {
		t.Fatal(err)
	}
	d := envs[0].GetMessage().GetMedia().GetDescriptor_()
	if len(d) == 0 || len(d) > envelope.MaxDescriptor {
		t.Fatalf("descriptor length %d", len(d))
	}
	back, err := engine.ParseMedia(d)
	if err != nil {
		t.Fatal(err)
	}
	if !back.Equal(m) {
		t.Fatal("descriptor does not decode to the attachment's media")
	}
}

func TestEdit(t *testing.T) {
	c := chat(t, "42")
	alice := phone(t, "+15550100001")
	tests := []struct {
		name string
		in   engine.Edit
		want *runnerv1.InboxEnvelope
	}{
		{
			name: "edit with fingerprint",
			in:   engine.Edit{Chat: c, ID: "100", Sender: alice, Timestamp: ts, Text: "fixed", Fingerprint: "0123456789abcdef"},
			want: msgEnv(&runnerv1.Message{
				Chat: "gm:42", Id: "100~0123456789abcdef", Sender: "gm:+15550100001", Timestamp: timestamppb.New(ts),
				Kind: runnerv1.MessageKind_MESSAGE_KIND_EDIT, Text: "fixed", Origin: live(),
				Target: &runnerv1.MessageKey{Chat: "gm:42", Id: "100", Participant: "gm:+15550100001"},
			}),
		},
		{
			name: "own edit without fingerprint",
			in:   engine.Edit{Chat: c, ID: "100", Sender: alice, FromMe: true, Timestamp: ts, Subject: "S", Text: "fixed"},
			want: msgEnv(&runnerv1.Message{
				Chat: "gm:42", Id: "100~" + contentHash("S\x00fixed"), Sender: "gm:+15550100001", FromMe: true, Timestamp: timestamppb.New(ts),
				Kind: runnerv1.MessageKind_MESSAGE_KIND_EDIT, Text: "S\nfixed", Origin: live(),
				Target: &runnerv1.MessageKey{Chat: "gm:42", Id: "100", FromMe: true, Participant: "gm:+15550100001"},
			}),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := envelope.FromEdit(tt.in, "")
			if err != nil {
				t.Fatal(err)
			}
			assertEnvelopes(t, got, []*runnerv1.InboxEnvelope{tt.want})
		})
	}
}

func TestEditCarriesResolvedAttachments(t *testing.T) {
	c := chat(t, "42")
	alice := phone(t, "+15550100001")
	photo := media(t, "media-1", "image/jpeg", 2048, engine.MediaImage)
	doc := media(t, "media-4", "application/pdf", 9000, engine.MediaFile)
	in := engine.Edit{Chat: c, ID: "100", Sender: alice, Timestamp: ts, Text: "files", Fingerprint: "ab", Attachments: []engine.Attachment{
		{Kind: engine.MediaImage, MimeType: "image/jpeg", Size: 2048, Media: photo},
		{Kind: engine.MediaFile, MimeType: "application/pdf", Size: 9000, Media: doc},
	}}
	photoD, _ := photo.MarshalBinary()
	docD, _ := doc.MarshalBinary()
	got, err := envelope.FromEdit(in, "r1")
	if err != nil {
		t.Fatal(err)
	}
	assertEnvelopes(t, got, []*runnerv1.InboxEnvelope{
		msgEnv(&runnerv1.Message{
			Chat: "gm:42", Id: "100~ab~r1", Sender: "gm:+15550100001", Timestamp: timestamppb.New(ts),
			Kind: runnerv1.MessageKind_MESSAGE_KIND_EDIT, Text: "files", Origin: live(),
			Media:  &runnerv1.MediaInfo{Type: "image/jpeg", Kind: runnerv1.MediaKind_MEDIA_KIND_IMAGE, DeclaredBytes: 2048, Descriptor_: photoD},
			Target: &runnerv1.MessageKey{Chat: "gm:42", Id: "100", Participant: "gm:+15550100001"},
		}),
		msgEnv(&runnerv1.Message{
			Chat: "gm:42", Id: "100~ab~r1.2", Sender: "gm:+15550100001", Timestamp: timestamppb.New(ts),
			Kind: runnerv1.MessageKind_MESSAGE_KIND_EDIT, Origin: live(),
			Media:  &runnerv1.MediaInfo{Type: "application/pdf", Kind: runnerv1.MediaKind_MEDIA_KIND_DOCUMENT, DeclaredBytes: 9000, Descriptor_: docD},
			Target: &runnerv1.MessageKey{Chat: "gm:42", Id: "100.2", Participant: "gm:+15550100001"},
		}),
	})
}

func TestEditIDIsStableAndDistinct(t *testing.T) {
	c := chat(t, "42")
	alice := phone(t, "+15550100001")
	a := engine.Edit{Chat: c, ID: "100", Sender: alice, Text: "one"}
	b := engine.Edit{Chat: c, ID: "100", Sender: alice, Text: "two"}
	same := a
	same.Timestamp = ts
	if envelope.EditID(a, "") != envelope.EditID(same, "") || envelope.EditID(a, "r") != envelope.EditID(same, "r") {
		t.Fatal("edit id is not stable")
	}
	if envelope.EditID(a, "") == envelope.EditID(b, "") {
		t.Fatal("different edits share an id")
	}
	if envelope.EditID(a, "r1") == envelope.EditID(a, "r2") || envelope.EditID(a, "r1") == envelope.EditID(a, "") {
		t.Fatal("different revisions of one content share an id")
	}
	if envelope.EditID(a, "") == "100" || envelope.RevokeID(engine.Revoke{ID: "100"}) == "100" {
		t.Fatal("an edit or revoke reuses its target's id")
	}
}

func TestRevoke(t *testing.T) {
	in := engine.Revoke{Chat: chat(t, "42"), ID: "100", Sender: phone(t, "+15550100001"), FromMe: true, Timestamp: ts}
	got, err := envelope.Translate(in)
	if err != nil {
		t.Fatal(err)
	}
	assertEnvelopes(t, got, []*runnerv1.InboxEnvelope{msgEnv(&runnerv1.Message{
		Chat: "gm:42", Id: "100~revoke", Sender: "gm:+15550100001", FromMe: true, Timestamp: timestamppb.New(ts),
		Kind: runnerv1.MessageKind_MESSAGE_KIND_REVOKE, Origin: live(),
		Target: &runnerv1.MessageKey{Chat: "gm:42", Id: "100", FromMe: true, Participant: "gm:+15550100001"},
	})})
}

func TestConversation(t *testing.T) {
	c := chat(t, "77")
	me := phone(t, "+15550100009")
	alice := phone(t, "+15550100001")
	bob := address(t, "bob@example.org")
	tests := []struct {
		name string
		in   engine.Conversation
		want []*runnerv1.InboxEnvelope
	}{
		{
			name: "group with self, deduplicated, nameless skipped",
			in: engine.Conversation{Chat: c, Group: true, Name: "Team", Participants: []engine.Participant{
				{ID: me, Self: true, Name: "Me"}, {ID: alice, Name: "Alice"}, {ID: bob}, {ID: alice}, {Name: "ghost"},
			}},
			want: []*runnerv1.InboxEnvelope{{V: 1, Event: &runnerv1.InboxEnvelope_Group{Group: &runnerv1.Group{
				Chat: "gm:77", Subject: "Team", Origin: live(), Members: []*runnerv1.Participant{
					{User: "gm:+15550100009"}, {User: "gm:+15550100001"}, {User: "gm:bob@example.org"},
				},
			}}}},
		},
		{
			name: "group without members",
			in:   engine.Conversation{Chat: c, Group: true},
			want: []*runnerv1.InboxEnvelope{{V: 1, Event: &runnerv1.InboxEnvelope_Group{Group: &runnerv1.Group{Chat: "gm:77", Origin: live()}}}},
		},
		{
			name: "direct with name",
			in: engine.Conversation{Chat: c, Name: "Alice", Participants: []engine.Participant{
				{ID: me, Self: true, Name: "Me"}, {ID: alice, Name: "Alice A"},
			}},
			want: []*runnerv1.InboxEnvelope{{V: 1, Event: &runnerv1.InboxEnvelope_Contact{Contact: &runnerv1.ContactName{
				User: "gm:+15550100001", FullName: "Alice A",
			}}}},
		},
		{
			name: "direct without name",
			in:   engine.Conversation{Chat: c, Participants: []engine.Participant{{ID: me, Self: true}, {ID: alice}}},
		},
		{
			name: "direct with only self",
			in:   engine.Conversation{Chat: c, Participants: []engine.Participant{{ID: me, Self: true, Name: "Me"}}},
		},
		{
			name: "direct other without id",
			in:   engine.Conversation{Chat: c, Participants: []engine.Participant{{Name: "Nobody"}}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := envelope.Translate(tt.in)
			if err != nil {
				t.Fatal(err)
			}
			assertEnvelopes(t, got, tt.want)
		})
	}
}

func TestInvalid(t *testing.T) {
	c := chat(t, "42")
	alice := phone(t, "+15550100001")
	tests := []struct {
		name string
		in   engine.Event
	}{
		{"message without chat", engine.Message{ID: "1", Sender: alice}},
		{"message without id", engine.Message{Chat: c, Sender: alice}},
		{"message without sender", engine.Message{Chat: c, ID: "1"}},
		{"message with invalid utf-8 id", engine.Message{Chat: c, ID: "\xff", Sender: alice}},
		{"message with invalid utf-8 send id", engine.Message{Chat: c, ID: "1", SendID: "\xfe", Sender: alice}},
		{"edit without chat", engine.Edit{ID: "1", Sender: alice}},
		{"edit without id", engine.Edit{Chat: c, Sender: alice}},
		{"edit without sender", engine.Edit{Chat: c, ID: "1"}},
		{"edit with invalid fingerprint", engine.Edit{Chat: c, ID: "1", Sender: alice, Fingerprint: "\xff"}},
		{"revoke without chat", engine.Revoke{ID: "1", Sender: alice}},
		{"revoke without id", engine.Revoke{Chat: c, Sender: alice}},
		{"revoke without sender", engine.Revoke{Chat: c, ID: "1"}},
		{"group without chat", engine.Conversation{Group: true, Name: "x"}},
		{"direct without chat", engine.Conversation{Participants: []engine.Participant{{ID: alice, Name: "A"}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := envelope.Translate(tt.in)
			if !errors.Is(err, envelope.ErrInvalid) || got != nil {
				t.Fatalf("got %v, %v; want ErrInvalid", got, err)
			}
		})
	}
}

func TestNonDataEvents(t *testing.T) {
	for _, ev := range []engine.Event{nil, engine.Connected{Epoch: 1}, engine.PairingQR{Payload: "secret"}, engine.SessionChanged{}} {
		got, err := envelope.Translate(ev)
		if err != nil || got != nil {
			t.Fatalf("%T: got %v, %v", ev, got, err)
		}
	}
}

func TestMarshalIsDeterministic(t *testing.T) {
	env := &runnerv1.InboxEnvelope{V: 1, Event: &runnerv1.InboxEnvelope_Group{Group: &runnerv1.Group{
		Chat: "gm:1", Subject: "s", Members: []*runnerv1.Participant{{User: "gm:+15550100001"}, {User: "gm:+15550100002"}},
	}}}
	first, err := envelope.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	for range 50 {
		again, err := envelope.Marshal(proto.Clone(env).(*runnerv1.InboxEnvelope))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(first, again) {
			t.Fatal("encoding differs between runs")
		}
	}
	var back runnerv1.InboxEnvelope
	if err := proto.Unmarshal(first, &back); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(env, &back) {
		t.Fatal("round trip differs")
	}
}
