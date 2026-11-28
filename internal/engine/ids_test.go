package engine_test

import (
	"encoding/json"
	"errors"
	"math/rand"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"testing/quick"

	"github.com/comms-broker/gm-runner/internal/engine"
)

func TestChatID(t *testing.T) {
	valid := []string{"1", "12345", "abc-DEF_9.x:y", strings.Repeat("9", 128)}
	for _, conv := range valid {
		c, err := engine.NewChatID(conv)
		if err != nil {
			t.Fatalf("NewChatID(%q) = %v", conv, err)
		}
		if c.String() != "gm:"+conv || c.ConversationID() != conv || c.IsZero() {
			t.Fatalf("ChatID(%q) = %q", conv, c)
		}
		parsed, err := engine.ParseChatID(c.String())
		if err != nil || parsed != c {
			t.Fatalf("ParseChatID(%q) = %v, %v", c, parsed, err)
		}
	}
	for _, bad := range []string{"", "gm:", "1", "GM:1", "gm: 1", "gm:a b", "gm:\x00", "gm:é", "gm:" + strings.Repeat("9", 129), "wa:1"} {
		if _, err := engine.ParseChatID(bad); !errors.Is(err, engine.ErrInvalidChatID) {
			t.Fatalf("ParseChatID(%q) = %v", bad, err)
		}
	}
	var zero engine.ChatID
	if !zero.IsZero() || zero.String() != "" {
		t.Fatal("zero ChatID")
	}
	if _, err := zero.MarshalText(); err == nil {
		t.Fatal("a zero ChatID marshalled")
	}
}

func TestParticipantID(t *testing.T) {
	tests := []struct {
		raw, want string
		phone     bool
	}{
		{"+15550100021", "gm:+15550100021", true},
		{" +1 (555) 010-0021 ", "gm:+15550100021", true},
		{"+1.555.010.0021", "gm:+15550100021", true},
		{"12345", "gm:12345", false},
		{"(555) 010-0021", "gm:5550100021", false},
		{"MyBank", "gm:mybank", false},
		{"Alice@Example.COM", "gm:alice@example.com", false},
		{"Bank Alerts", "gm:bankalerts", false},
		{"ÉCOLE", "gm:école", false},
	}
	for _, tt := range tests {
		p, err := engine.ParticipantFromAddress(tt.raw)
		if err != nil {
			t.Fatalf("ParticipantFromAddress(%q) = %v", tt.raw, err)
		}
		if p.String() != tt.want {
			t.Fatalf("ParticipantFromAddress(%q) = %q, want %q", tt.raw, p, tt.want)
		}
		if _, ok := p.Phone(); ok != tt.phone {
			t.Fatalf("%q Phone() ok = %v", p, ok)
		}
		parsed, err := engine.ParseParticipantID(tt.want)
		if err != nil || parsed != p {
			t.Fatalf("ParseParticipantID(%q) = %v, %v", tt.want, parsed, err)
		}
	}
	for _, bad := range []string{"", "   ", "+", "+0123456789", "+12345", "+1234567890123456", "+1555abc0100", "a\x00b", "\u200b"} {
		if p, err := engine.ParticipantFromAddress(bad); err == nil {
			t.Fatalf("ParticipantFromAddress(%q) = %q, want an error", bad, p)
		}
	}
	for _, bad := range []string{"", "gm:", "+15550100021", "gm:+1 5550100021", "gm:+015550100021", "gm:MyBank", "gm:a b", "tel:+15550100021", "gm:+1555"} {
		if _, err := engine.ParseParticipantID(bad); !errors.Is(err, engine.ErrInvalidParticipantID) {
			t.Fatalf("ParseParticipantID(%q) = %v", bad, err)
		}
	}
	if _, err := engine.ParticipantFromPhone("5550100021"); !errors.Is(err, engine.ErrInvalidPhone) {
		t.Fatalf("ParticipantFromPhone without a plus = %v", err)
	}
}

func TestIDsMarshalAsText(t *testing.T) {
	type wire struct {
		Chat engine.ChatID        `json:"chat"`
		From engine.ParticipantID `json:"from"`
	}
	c, _ := engine.NewChatID("77")
	p, _ := engine.ParticipantFromPhone("+15550100021")
	b, err := json.Marshal(wire{Chat: c, From: p})
	if err != nil || string(b) != `{"chat":"gm:77","from":"gm:+15550100021"}` {
		t.Fatalf("Marshal = %s, %v", b, err)
	}
	var back wire
	if err := json.Unmarshal(b, &back); err != nil || back.Chat != c || back.From != p {
		t.Fatalf("Unmarshal = %+v, %v", back, err)
	}
	if err := json.Unmarshal([]byte(`{"chat":"x","from":"gm:+15550100021"}`), &back); err == nil {
		t.Fatal("an invalid chat id was accepted")
	}
	if err := json.Unmarshal([]byte(`{"chat":"gm:1","from":"gm:A"}`), &back); err == nil {
		t.Fatal("an invalid participant id was accepted")
	}
}

type e164 string

func (e164) Generate(r *rand.Rand, _ int) reflect.Value {
	n := 7 + r.Intn(9)
	var b strings.Builder
	b.WriteByte('+')
	b.WriteByte(byte('1' + r.Intn(9)))
	for i := 1; i < n; i++ {
		b.WriteByte(byte('0' + r.Intn(10)))
	}
	return reflect.ValueOf(e164(b.String()))
}

type address string

const addressAlphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789@._- éß"

func (address) Generate(r *rand.Rand, _ int) reflect.Value {
	letters := []rune(addressAlphabet)
	n := 1 + r.Intn(40)
	out := make([]rune, 0, n)
	for range n {
		out = append(out, letters[r.Intn(len(letters))])
	}
	return reflect.ValueOf(address(string(out)))
}

type convID string

func (convID) Generate(r *rand.Rand, _ int) reflect.Value {
	n := 1 + r.Intn(128)
	b := make([]byte, n)
	for i := range b {
		b[i] = byte('!' + r.Intn('~'-'!'+1))
	}
	return reflect.ValueOf(convID(string(b)))
}

func quickConfig() *quick.Config {
	return &quick.Config{MaxCount: 2000, Rand: rand.New(rand.NewSource(7))}
}

func TestPropertyPhoneRoundTrip(t *testing.T) {
	prop := func(n e164) bool {
		p, err := engine.ParticipantFromPhone(string(n))
		if err != nil {
			return false
		}
		formatted := " " + string(n)[:2] + " (" + string(n)[2:] + ") "
		q, err := engine.ParticipantFromAddress(formatted)
		if err != nil || q != p {
			return false
		}
		parsed, err := engine.ParseParticipantID(p.String())
		phone, ok := parsed.Phone()
		return err == nil && parsed == p && ok && phone == string(n) && p.String() == "gm:"+string(n)
	}
	if err := quick.Check(prop, quickConfig()); err != nil {
		t.Fatal(err)
	}
}

func TestPropertyAddressNormalisation(t *testing.T) {
	prop := func(a address) bool {
		p, err := engine.ParticipantFromAddress(string(a))
		if err != nil {
			return strings.TrimSpace(string(a)) == "" || strings.HasPrefix(strings.TrimSpace(string(a)), "+")
		}
		s := p.String()
		parsed, err := engine.ParseParticipantID(s)
		if err != nil || parsed != p || parsed.String() != s {
			return false
		}
		again, err := engine.ParticipantFromAddress(strings.TrimPrefix(s, "gm:"))
		return err == nil && again == p && !strings.ContainsAny(s, " \t") && s == strings.ToLower(s)
	}
	if err := quick.Check(prop, quickConfig()); err != nil {
		t.Fatal(err)
	}
}

func TestPropertyChatIDRoundTrip(t *testing.T) {
	prop := func(c convID) bool {
		id, err := engine.NewChatID(string(c))
		if err != nil {
			return false
		}
		parsed, err := engine.ParseChatID(id.String())
		return err == nil && parsed == id && parsed.ConversationID() == string(c)
	}
	if err := quick.Check(prop, quickConfig()); err != nil {
		t.Fatal(err)
	}
}

func TestPropertyParseNeverAcceptsNonCanonical(t *testing.T) {
	prop := func(s string) bool {
		if p, err := engine.ParseParticipantID(s); err == nil && p.String() != s {
			return false
		}
		if c, err := engine.ParseChatID(s); err == nil && c.String() != s {
			return false
		}
		return true
	}
	if err := quick.Check(prop, quickConfig()); err != nil {
		t.Fatal(err)
	}
}

func FuzzParseParticipantID(f *testing.F) {
	for _, s := range []string{"gm:+15550100021", "gm:mybank", "gm:12345", "gm:", "+1", "gm:+1 555"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		p, err := engine.ParseParticipantID(s)
		if err != nil {
			return
		}
		if p.String() != s {
			t.Fatalf("ParseParticipantID(%q).String() = %q", s, p)
		}
		again, err := engine.ParticipantFromAddress(strings.TrimPrefix(s, "gm:"))
		if err != nil || again != p {
			t.Fatalf("re-normalising %q = %q, %v", s, again, err)
		}
	})
}

func TestNormalizeE164(t *testing.T) {
	for in, want := range map[string]string{"+15550100021": "+15550100021", "+44 20 7946 0958": "+442079460958", " +1-555-010-0021 ": "+15550100021"} {
		if got, ok := engine.NormalizeE164(in); !ok || got != want {
			t.Fatalf("NormalizeE164(%q) = %q, %v", in, got, ok)
		}
	}
	for _, in := range []string{"15550100021", "+1555", "+0555010002", "+1555O100021", "++15550100021", "+" + strconv.Itoa(1e9) + "1234567"} {
		if got, ok := engine.NormalizeE164(in); ok {
			t.Fatalf("NormalizeE164(%q) = %q, want rejection", in, got)
		}
	}
}
