package envelope_test

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/envelope"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

type gen struct{ r *rand.Rand }

func (g gen) str() string {
	alphabet := []string{"", "a", "Z", "0", "7", "+", " ", "~", ".", "@", "-", "\xff", "\x00", "é", "日", "\n", "tmp_"}
	var b strings.Builder
	for range g.r.IntN(12) {
		b.WriteString(alphabet[g.r.IntN(len(alphabet))])
	}
	return b.String()
}

func (g gen) chat() engine.ChatID {
	c, _ := engine.NewChatID(g.str())
	return c
}

func (g gen) participant() engine.ParticipantID {
	var p engine.ParticipantID
	switch g.r.IntN(3) {
	case 0:
		p, _ = engine.ParticipantFromPhone("+1555" + strings.Repeat("0", g.r.IntN(12)) + "1")
	case 1:
		p, _ = engine.ParticipantFromAddress(g.str())
	}
	return p
}

func (g gen) attachments() []engine.Attachment {
	out := make([]engine.Attachment, g.r.IntN(5))
	for i := range out {
		key := make([]byte, engine.MediaKeySize*g.r.IntN(2))
		m, _ := engine.NewMedia(g.str(), key, g.str(), g.r.Int64N(1<<20), engine.MediaKind(g.r.IntN(5)))
		out[i] = engine.Attachment{Kind: engine.MediaKind(g.r.IntN(7)), MimeType: g.str(), Size: g.r.Int64N(1<<20) - 10, Name: g.str(), Media: m}
	}
	return out
}

func (g gen) time() time.Time {
	if g.r.IntN(4) == 0 {
		return time.Time{}
	}
	return time.Unix(g.r.Int64N(1<<34)-(1<<33), g.r.Int64N(1e9)).UTC()
}

func (g gen) event() engine.Event {
	switch g.r.IntN(5) {
	case 0:
		return engine.Message{
			Chat: g.chat(), ID: g.str(), SendID: g.str(), Sender: g.participant(), FromMe: g.r.IntN(2) == 0,
			Timestamp: g.time(), Text: g.str(), Subject: g.str(), ReplyTo: g.str(), Attachments: g.attachments(),
			Fingerprint: g.str(), Unsupported: g.r.IntN(3) == 0,
		}
	case 1:
		return engine.Edit{
			Chat: g.chat(), ID: g.str(), Sender: g.participant(), FromMe: g.r.IntN(2) == 0, Timestamp: g.time(),
			Text: g.str(), Subject: g.str(), Attachments: g.attachments(), Fingerprint: g.str(),
		}
	case 2:
		return engine.Revoke{Chat: g.chat(), ID: g.str(), Sender: g.participant(), FromMe: g.r.IntN(2) == 0, Timestamp: g.time()}
	case 3:
		ps := make([]engine.Participant, g.r.IntN(6))
		for i := range ps {
			ps[i] = engine.Participant{ID: g.participant(), Key: g.str(), Name: g.str(), Self: g.r.IntN(3) == 0}
		}
		return engine.Conversation{Chat: g.chat(), Name: g.str(), Group: g.r.IntN(2) == 0, Participants: ps}
	}
	return engine.Connected{Epoch: g.r.Uint64()}
}

func hasPrefix(t testing.TB, what, id string) {
	t.Helper()
	if !strings.HasPrefix(id, engine.IDPrefix) || len(id) == len(engine.IDPrefix) {
		t.Fatalf("%s %q lacks the %s prefix", what, id, engine.IDPrefix)
	}
}

func checkEnvelopes(t testing.TB, ev engine.Event, envs []*runnerv1.InboxEnvelope, err error) {
	t.Helper()
	if err != nil {
		if !errors.Is(err, envelope.ErrInvalid) {
			t.Fatalf("unexpected error %v", err)
		}
		if envs != nil {
			t.Fatal("envelopes returned with an error")
		}
		return
	}
	if m, ok := ev.(engine.Message); ok && len(envs) != max(len(m.Attachments), 1) {
		t.Fatalf("message gave %d envelopes for %d attachments", len(envs), len(m.Attachments))
	}
	if e, ok := ev.(engine.Edit); ok && len(envs) != max(len(e.Attachments), 1) {
		t.Fatalf("edit gave %d envelopes for %d attachments", len(envs), len(e.Attachments))
	}
	if !engine.IsData(ev) && envs != nil {
		t.Fatal("non-data event gave envelopes")
	}
	ids := map[string]bool{}
	for _, env := range envs {
		if env.GetV() != envelope.Version {
			t.Fatalf("version %d", env.GetV())
		}
		raw, err := envelope.Marshal(env)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		again, _ := envelope.Marshal(env)
		if !bytes.Equal(raw, again) {
			t.Fatal("encoding is not deterministic")
		}
		var back runnerv1.InboxEnvelope
		if err := proto.Unmarshal(raw, &back); err != nil || !proto.Equal(env, &back) {
			t.Fatalf("round trip: %v", err)
		}
		switch e := env.GetEvent().(type) {
		case *runnerv1.InboxEnvelope_Message:
			m := e.Message
			hasPrefix(t, "chat", m.GetChat())
			hasPrefix(t, "sender", m.GetSender())
			if m.GetId() == "" || ids[m.GetId()] {
				t.Fatalf("message id %q empty or repeated", m.GetId())
			}
			ids[m.GetId()] = true
			if tg := m.GetTarget(); tg != nil {
				hasPrefix(t, "target chat", tg.GetChat())
				hasPrefix(t, "target participant", tg.GetParticipant())
				if tg.GetId() == m.GetId() {
					t.Fatal("edit or revoke reuses its target's id")
				}
			}
			if len(m.GetMedia().GetDescriptor_()) > envelope.MaxDescriptor {
				t.Fatal("descriptor too long")
			}
			if m.GetOrigin() != runnerv1.MessageOrigin_MESSAGE_ORIGIN_LIVE {
				t.Fatal("origin is not live")
			}
		case *runnerv1.InboxEnvelope_Group:
			hasPrefix(t, "group chat", e.Group.GetChat())
			for _, p := range e.Group.GetMembers() {
				hasPrefix(t, "member", p.GetUser())
			}
		case *runnerv1.InboxEnvelope_Contact:
			hasPrefix(t, "contact", e.Contact.GetUser())
			if e.Contact.GetFullName() == "" {
				t.Fatal("contact without a name")
			}
		default:
			t.Fatalf("unexpected envelope %T", e)
		}
	}
}

func TestPropertyTranslation(t *testing.T) {
	for seed := range uint64(20000) {
		g := gen{r: rand.New(rand.NewPCG(seed, 0x9e3779b97f4a7c15))}
		ev := g.event()
		envs, err := envelope.Translate(ev)
		checkEnvelopes(t, ev, envs, err)
	}
}

func FuzzTranslate(f *testing.F) {
	f.Add(uint8(0), "42", "100", "", "+15550100001", "hello", "", "", uint8(0), false, false)
	f.Add(uint8(0), "42", "100", "tmp_1", "bob@example.org", "", "subj", "99", uint8(3), true, true)
	f.Add(uint8(1), "42", "100", "", "+15550100001", "edit", "", "fp", uint8(1), false, false)
	f.Add(uint8(2), "42", "100", "", "", "", "", "", uint8(0), true, false)
	f.Add(uint8(3), "77", "", "", "+15550100001", "Team", "Alice", "", uint8(2), false, true)
	f.Add(uint8(3), "77", "", "", "+15550100001", "", "Alice", "", uint8(1), false, false)
	f.Fuzz(func(t *testing.T, kind uint8, conv, id, sendID, sender, text, extra, ref string, n uint8, fromMe, flag bool) {
		c, _ := engine.NewChatID(conv)
		p, _ := engine.ParticipantFromAddress(sender)
		atts := make([]engine.Attachment, int(n%6))
		for i := range atts {
			m, _ := engine.NewMedia(ref, bytes.Repeat([]byte{byte(i)}, engine.MediaKeySize), extra, int64(i), engine.MediaKind(i))
			atts[i] = engine.Attachment{Kind: engine.MediaKind(n), MimeType: extra, Size: int64(n) - 3, Media: m}
		}
		var ev engine.Event
		switch kind % 4 {
		case 0:
			ev = engine.Message{Chat: c, ID: id, SendID: sendID, Sender: p, FromMe: fromMe, Text: text, Subject: extra, ReplyTo: ref, Attachments: atts, Unsupported: flag}
		case 1:
			ev = engine.Edit{Chat: c, ID: id, Sender: p, FromMe: fromMe, Text: text, Subject: extra, Fingerprint: ref, Attachments: atts}
		case 2:
			ev = engine.Revoke{Chat: c, ID: id, Sender: p, FromMe: fromMe}
		default:
			ps := []engine.Participant{{ID: p, Name: extra, Self: fromMe}}
			if q, err := engine.ParticipantFromAddress(ref); err == nil {
				ps = append(ps, engine.Participant{ID: q, Name: text})
			}
			ev = engine.Conversation{Chat: c, Name: text, Group: flag, Participants: ps}
		}
		envs, err := envelope.Translate(ev)
		checkEnvelopes(t, ev, envs, err)
	})
}
