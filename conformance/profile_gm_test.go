package conformance

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/comms-broker/gm-runner/conformance/suite"
	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const (
	gmOwner     = "15550100010"
	gmOther     = "+15550100019"
	gmWrong     = "15550100777"
	gmSendTo    = "+15550100021"
	gmSendChat  = "880021"
	gmLinkChat  = "990031"
	gmPDFBytes  = 640<<10 + 17
	gmSmallFile = 377
)

var (
	gmContacts = []struct{ chat, number string }{{"880031", "+15550100031"}, {"880032", "+15550100032"}, {"880033", "+15550100033"}}
	gmEpoch    = time.Date(2026, 11, 2, 9, 0, 0, 0, time.UTC)
)

func TestConformance(t *testing.T) {
	target := suite.Target{Binary: os.Getenv("CB_CONFORMANCE_BIN"), Image: os.Getenv("CB_CONFORMANCE_IMAGE")}
	if target.Image == "" && target.Binary == "" {
		target.Binary = filepath.Join(t.TempDir(), "gm-runner")
		build := exec.CommandContext(t.Context(), "go", "build", "-o", target.Binary, "./cmd/gm-runner")
		build.Dir = ".."
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("go build ./cmd/gm-runner: %v\n%s", err, out)
		}
	}
	suite.Run(t, suite.Profile{
		Target:                target,
		ProtoDir:              filepath.Join("..", "proto"),
		Channel:               runnerv1.Channel_CHANNEL_GM,
		ChannelName:           "gm",
		Prefix:                engine.IDPrefix,
		PairMethod:            runnerv1.PairMethod_PAIR_METHOD_QR,
		SecretEvent:           "pairing.qr",
		UnsupportedPairMethod: runnerv1.PairMethod_PAIR_METHOD_CODE,
		ExpectedNumber:        gmOwner,
		WrongNumber:           gmWrong,
		Identity:              "+" + gmOwner,
		Engine:                "fake",
		License:               "AGPL-3.0-or-later",
		SourceURL:             "https://github.com/comms-broker/gm-runner",
		Capabilities:          suite.Capabilities{History: false, PhoneUnreachable: true, QRRefresh: true, ReconnectsAfterRefusal: true},
		SendChat:              chatID(gmSendChat),
		Self:                  participant("+" + gmOwner),
		StopReasons: []runnerv1.DisconnectReason{
			runnerv1.DisconnectReason_DISCONNECT_REASON_REPLACED,
			runnerv1.DisconnectReason_DISCONNECT_REASON_LOGGED_OUT,
			runnerv1.DisconnectReason_DISCONNECT_REASON_CONNECT_FAILURE,
			runnerv1.DisconnectReason_DISCONNECT_REASON_OUTDATED,
		},
		OtherPairMethods: []suite.PairVariant{{
			Method:  runnerv1.PairMethod_PAIR_METHOD_GOOGLE_ACCOUNT,
			Cookies: map[string]string{"SAPISID": "conformance-sapisid-value", "SID": "conformance-sid-value"},
		}},
		Sensitive:    []string{gmSendTo, strings.TrimPrefix(gmSendTo, "+"), gmSendChat, gmWrong},
		Script:       gmScript,
		SameEnvelope: sameEnvelope,
	})
}

var editRevision = regexp.MustCompile(`^~[0-9a-z]+$`)

func sameEnvelope(got, want *runnerv1.InboxEnvelope) bool {
	g, w := got.GetMessage(), want.GetMessage()
	if g.GetKind() == runnerv1.MessageKind_MESSAGE_KIND_EDIT && w.GetKind() == runnerv1.MessageKind_MESSAGE_KIND_EDIT {
		if rest, ok := strings.CutPrefix(g.GetId(), w.GetId()); ok && editRevision.MatchString(rest) {
			got = proto.Clone(got).(*runnerv1.InboxEnvelope)
			got.GetMessage().Id = w.GetId()
		}
	}
	return proto.Equal(got, want)
}

func chatID(conversation string) string { return engine.IDPrefix + conversation }

func participant(e164 string) string { return engine.IDPrefix + e164 }

type gmStep map[string]any

type gmBuilder struct {
	steps     []gmStep
	inbox     []*runnerv1.InboxEnvelope
	marks     []int
	n         int
	sensitive []string
	fetches   map[string]codes.Code
}

func (b *gmBuilder) conversation(chat, number string) {
	b.steps = append(b.steps, gmStep{"conversation": map[string]any{"id": chat, "rcs": true, "participants": []map[string]string{{"address": number}}}})
	b.sensitive = append(b.sensitive, chat, number, strings.TrimPrefix(number, "+"))
}

func (b *gmBuilder) message(chat, from, text string) (map[string]any, *runnerv1.Message) {
	b.n++
	id := fmt.Sprintf("CONF-%05d", b.n)
	ts := gmEpoch.Add(time.Duration(b.n) * time.Second)
	raw := map[string]any{"chat": chat, "id": id, "from": from, "text": text, "ts": ts}
	want := &runnerv1.Message{Chat: chatID(chat), Id: id, Sender: participant(from), Timestamp: timestamppb.New(ts),
		Kind: runnerv1.MessageKind_MESSAGE_KIND_TEXT, Text: text, Origin: runnerv1.MessageOrigin_MESSAGE_ORIGIN_LIVE}
	if text != "" {
		b.sensitive = append(b.sensitive, text)
	}
	b.sensitive = append(b.sensitive, id)
	return raw, want
}

func (b *gmBuilder) emit(raw map[string]any, want *runnerv1.Message) {
	b.steps = append(b.steps, gmStep{"message": raw})
	b.inbox = append(b.inbox, &runnerv1.InboxEnvelope{V: 1, Event: &runnerv1.InboxEnvelope_Message{Message: want}})
}

func (b *gmBuilder) texts(count int) {
	for range count {
		c := gmContacts[b.n%len(gmContacts)]
		raw, want := b.message(c.chat, c.number, fmt.Sprintf("Synthetic conformance text number %05d", b.n+1))
		b.emit(raw, want)
	}
}

func fingerprint(text string) string {
	sum := sha256.Sum256([]byte(text + "\x00\x00"))
	return hex.EncodeToString(sum[:8])
}

func (b *gmBuilder) changes() {
	c := gmContacts[0]
	raw, want := b.message(c.chat, c.number, fmt.Sprintf("Synthetic text that is edited and revoked %05d", b.n+1))
	b.emit(raw, want)
	original := want
	target := &runnerv1.MessageKey{Chat: original.Chat, Id: original.Id, Participant: original.Sender}

	text := fmt.Sprintf("Synthetic replacement text %05d", b.n+1)
	ts := gmEpoch.Add(time.Duration(b.n+1) * time.Second)
	b.n++
	b.steps = append(b.steps, gmStep{"edit": map[string]any{"chat": c.chat, "id": original.Id, "text": text, "ts": ts}})
	b.inbox = append(b.inbox, &runnerv1.InboxEnvelope{V: 1, Event: &runnerv1.InboxEnvelope_Message{Message: &runnerv1.Message{
		Chat: original.Chat, Id: original.Id + "~" + fingerprint(text), Sender: original.Sender, Timestamp: timestamppb.New(ts),
		Kind: runnerv1.MessageKind_MESSAGE_KIND_EDIT, Text: text, Target: target, Origin: runnerv1.MessageOrigin_MESSAGE_ORIGIN_LIVE}}})
	b.sensitive = append(b.sensitive, text)

	ts = gmEpoch.Add(time.Duration(b.n+1) * time.Second)
	b.n++
	b.steps = append(b.steps, gmStep{"revoke": map[string]any{"chat": c.chat, "id": original.Id, "ts": ts}})
	b.inbox = append(b.inbox, &runnerv1.InboxEnvelope{V: 1, Event: &runnerv1.InboxEnvelope_Message{Message: &runnerv1.Message{
		Chat: original.Chat, Id: original.Id + "~revoke", Sender: original.Sender, Timestamp: timestamppb.New(ts),
		Kind: runnerv1.MessageKind_MESSAGE_KIND_REVOKE, Target: target, Origin: runnerv1.MessageOrigin_MESSAGE_ORIGIN_LIVE}}})
}

func (b *gmBuilder) identityLink() {
	c := gmContacts[0]
	b.conversation(gmLinkChat, c.number)
	b.inbox = append(b.inbox, &runnerv1.InboxEnvelope{V: 1, Event: &runnerv1.InboxEnvelope_Identity{Identity: &runnerv1.IdentityLink{
		FromId: chatID(c.chat), ToId: chatID(gmLinkChat), Source: "rcs_fallback"}}})
	raw, want := b.message(gmLinkChat, c.number, fmt.Sprintf("Synthetic text under the second conversation %05d", b.n+1))
	b.emit(raw, want)
}

func (b *gmBuilder) attachment(mime string, size int, fetch string, code codes.Code) {
	c := gmContacts[1]
	raw, want := b.message(c.chat, c.number, "")
	delete(raw, "text")
	data := bytes.Repeat([]byte(want.Id+" synthetic attachment bytes\n"), size/len(want.Id)+1)[:size]
	att := map[string]any{"mime_type": mime, "data_base64": base64.StdEncoding.EncodeToString(data)}
	if fetch != "" {
		att["fetch"] = fetch
	}
	raw["attachment"] = att
	id := "fake-media-" + want.Id
	key := sha256.Sum256([]byte("fake-media-key:" + id))
	kind := engine.MediaKindFromMime(mime)
	m, err := engine.NewMedia(id, key[:], mime, int64(size), kind)
	if err != nil {
		panic(err)
	}
	descriptor, err := m.MarshalBinary()
	if err != nil {
		panic(err)
	}
	want.Kind = runnerv1.MessageKind_MESSAGE_KIND_MEDIA
	want.Media = &runnerv1.MediaInfo{Type: mime, Kind: mediaKind(kind), DeclaredBytes: uint64(size), Descriptor_: descriptor}
	b.emit(raw, want)
	if code != codes.OK {
		if b.fetches == nil {
			b.fetches = map[string]codes.Code{}
		}
		b.fetches[want.Id] = code
	}
}

func mediaKind(k engine.MediaKind) runnerv1.MediaKind {
	switch k {
	case engine.MediaImage:
		return runnerv1.MediaKind_MEDIA_KIND_IMAGE
	case engine.MediaFile:
		return runnerv1.MediaKind_MEDIA_KIND_DOCUMENT
	}
	panic(fmt.Sprintf("the gm profile scripts no %v attachment", k))
}

func gmStop(r runnerv1.DisconnectReason) string {
	return map[runnerv1.DisconnectReason]string{
		runnerv1.DisconnectReason_DISCONNECT_REASON_REPLACED:        "replaced",
		runnerv1.DisconnectReason_DISCONNECT_REASON_LOGGED_OUT:      "logged_out",
		runnerv1.DisconnectReason_DISCONNECT_REASON_CONNECT_FAILURE: "connect_failure",
		runnerv1.DisconnectReason_DISCONNECT_REASON_OUTDATED:        "outdated",
	}[r]
}

func gmSendOutcome(o runnerv1.SendOutcome) string {
	return map[runnerv1.SendOutcome]string{
		runnerv1.SendOutcome_SEND_OUTCOME_SENT:                  "sent",
		runnerv1.SendOutcome_SEND_OUTCOME_REJECTED:              "rejected",
		runnerv1.SendOutcome_SEND_OUTCOME_UNKNOWN:               "unknown",
		runnerv1.SendOutcome_SEND_OUTCOME_RECIPIENT_UNAVAILABLE: "recipient_unavailable",
		runnerv1.SendOutcome_SEND_OUTCOME_NOT_CONNECTED:         "not_connected",
	}[o]
}

func ms(d time.Duration) int { return int(d / time.Millisecond) }

func gmScript(p suite.Plan) suite.Scenario {
	b := &gmBuilder{}
	script := map[string]any{}
	if p.Pair.OtherNumber {
		script["account"] = gmOther
		b.sensitive = append(b.sensitive, gmOther, strings.TrimPrefix(gmOther, "+"))
	}
	if p.Pair.Delay > 0 {
		script["pair"] = map[string]any{"outcome": "success", "delay_ms": ms(p.Pair.Delay)}
	}
	if p.Pair.Refreshes > 0 {
		script["qr_refreshes"] = p.Pair.Refreshes
	}
	if p.ConnectFailures > 0 {
		script["connect_failures"] = p.ConnectFailures
	}
	if p.Interval > 0 {
		script["interval_ms"] = ms(p.Interval)
	}
	if p.Send != nil {
		send := map[string]any{"outcome": gmSendOutcome(p.Send.Outcome)}
		if p.Send.Code != 0 {
			send["code"] = fmt.Sprint(p.Send.Code)
		}
		if p.Send.Delay > 0 {
			send["delay_ms"] = ms(p.Send.Delay)
		}
		script["send"] = send
	}
	b.conversation(gmSendChat, gmSendTo)
	for _, c := range gmContacts {
		b.conversation(c.chat, c.number)
	}
	for _, st := range p.Steps {
		switch {
		case st.Messages > 0:
			b.texts(st.Messages)
		case st.Changes:
			b.changes()
		case st.IdentityLink:
			b.identityLink()
		case st.Media:
			b.attachment("application/pdf", gmPDFBytes, "", codes.OK)
		case st.MediaFailures:
			b.attachment("image/jpeg", gmSmallFile, "corrupt", codes.DataLoss)
			b.attachment("image/jpeg", gmSmallFile, "gone", codes.NotFound)
			b.attachment("image/jpeg", gmSmallFile, "unavailable", codes.Unavailable)
		case st.Wait > 0:
			b.steps = append(b.steps, gmStep{"wait_ms": ms(st.Wait)})
		case st.Disconnect:
			b.steps = append(b.steps, gmStep{"disconnect": map[string]any{}})
		case st.Stop != 0:
			b.steps = append(b.steps, gmStep{"stop": gmStop(st.Stop)})
			if st.Stop == runnerv1.DisconnectReason_DISCONNECT_REASON_OUTDATED {
				script["newer_version"] = true
			}
		case st.PhoneUnreachable > 0:
			b.steps = append(b.steps, gmStep{"phone": "unreachable"}, gmStep{"wait_ms": ms(st.PhoneUnreachable)}, gmStep{"phone": "reachable"})
		default:
			panic(fmt.Sprintf("the gm profile cannot script step %+v", st))
		}
		b.marks = append(b.marks, len(b.inbox))
	}
	script["steps"] = b.steps
	raw, err := json.Marshal(script)
	if err != nil {
		panic(err)
	}
	return suite.Scenario{Script: raw, Inbox: b.inbox, Marks: b.marks, Fetches: b.fetches, Sensitive: b.sensitive}
}
