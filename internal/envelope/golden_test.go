package envelope_test

import (
	"encoding/hex"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/envelope"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

var update = flag.Bool("update", false, "rewrite the golden files")

func goldenEvents(t testing.TB) map[string]engine.Event {
	c := chat(t, "42")
	alice := phone(t, "+15550100001")
	me := phone(t, "+15550100009")
	photo := media(t, "media-1", "image/jpeg", 2048, engine.MediaImage)
	doc := media(t, "media-4", "application/pdf", 9000, engine.MediaFile)
	return map[string]engine.Event{
		"text": engine.Message{Chat: c, ID: "100", Sender: alice, Timestamp: ts, Text: "hello", ReplyTo: "99"},
		"echo": engine.Message{Chat: c, ID: "101", SendID: "tmp_123456789012", Sender: me, FromMe: true, Timestamp: ts, Text: "sent"},
		"media": engine.Message{Chat: c, ID: "200", Sender: alice, Timestamp: ts, Text: "files", Attachments: []engine.Attachment{
			{Kind: engine.MediaImage, MimeType: "image/jpeg", Size: 2048, Media: photo},
			{Kind: engine.MediaFile, MimeType: "application/pdf", Size: 9000, Media: doc},
			{Kind: engine.MediaVideo, MimeType: "video/mp4", Size: 10},
		}},
		"other": engine.Message{Chat: c, ID: "300", Sender: alice, Timestamp: ts, Unsupported: true},
		"edit":  engine.Edit{Chat: c, ID: "100", Sender: alice, Timestamp: ts, Text: "hello again", Fingerprint: "00112233445566ff"},
		"edit_media": engine.Edit{Chat: c, ID: "200", Sender: alice, Timestamp: ts, Text: "files", Fingerprint: "8899aabbccddeeff", Attachments: []engine.Attachment{
			{Kind: engine.MediaImage, MimeType: "image/jpeg", Size: 2048, Media: photo},
			{Kind: engine.MediaFile, MimeType: "application/pdf", Size: 9000, Media: doc},
		}},
		"revoke": engine.Revoke{Chat: c, ID: "100", Sender: alice, Timestamp: ts},
		"group": engine.Conversation{Chat: chat(t, "77"), Group: true, Name: "Team", Participants: []engine.Participant{
			{ID: me, Self: true}, {ID: alice, Name: "Alice"}, {ID: address(t, "bob@example.org")},
		}},
		"contact": engine.Conversation{Chat: c, Participants: []engine.Participant{{ID: me, Self: true}, {ID: alice, Name: "Alice A"}}},
	}
}

func TestGolden(t *testing.T) {
	for name, ev := range goldenEvents(t) {
		t.Run(name, func(t *testing.T) {
			envs, err := envelope.Translate(ev)
			if err != nil {
				t.Fatal(err)
			}
			var b strings.Builder
			for _, env := range envs {
				raw, err := envelope.Marshal(env)
				if err != nil {
					t.Fatal(err)
				}
				var back runnerv1.InboxEnvelope
				if err := proto.Unmarshal(raw, &back); err != nil || !proto.Equal(env, &back) {
					t.Fatalf("round trip failed: %v", err)
				}
				b.WriteString(hex.EncodeToString(raw))
				b.WriteByte('\n')
			}
			path := filepath.Join("testdata", "golden", name+".hex")
			if *update {
				if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			want, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("%v (run with -update to create it)", err)
			}
			if string(want) != b.String() {
				t.Fatalf("encoding of %s changed:\n got %s\nwant %s", name, b.String(), want)
			}
		})
	}
}
