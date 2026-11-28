// Package engine is the Google Messages engine without the protocol library: the client boundary, plain-data events, canonical identifiers and the supervisor that owns one account's session.
package engine

import (
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	IDPrefix          = "gm:"
	maxConversationID = 128
	maxAddress        = 128
	minE164Digits     = 7
	maxE164Digits     = 15
)

var (
	ErrInvalidChatID        = errors.New("engine: invalid chat id")
	ErrInvalidParticipantID = errors.New("engine: invalid participant id")
	ErrInvalidPhone         = errors.New("engine: not an E.164 phone number")
)

type ChatID struct{ conv string }

func NewChatID(conversationID string) (ChatID, error) {
	if !validConversationID(conversationID) {
		return ChatID{}, ErrInvalidChatID
	}
	return ChatID{conv: conversationID}, nil
}

func ParseChatID(s string) (ChatID, error) {
	rest, ok := strings.CutPrefix(s, IDPrefix)
	if !ok {
		return ChatID{}, ErrInvalidChatID
	}
	return NewChatID(rest)
}

func (c ChatID) String() string {
	if c.conv == "" {
		return ""
	}
	return IDPrefix + c.conv
}

func (c ChatID) ConversationID() string { return c.conv }

func (c ChatID) IsZero() bool { return c.conv == "" }

func (c ChatID) MarshalText() ([]byte, error) {
	if c.IsZero() {
		return nil, ErrInvalidChatID
	}
	return []byte(c.String()), nil
}

func (c *ChatID) UnmarshalText(b []byte) error {
	v, err := ParseChatID(string(b))
	if err != nil {
		return err
	}
	*c = v
	return nil
}

func validConversationID(s string) bool {
	if s == "" || len(s) > maxConversationID {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] <= ' ' || s[i] > '~' {
			return false
		}
	}
	return true
}

type ParticipantID struct{ addr string }

func ParticipantFromPhone(number string) (ParticipantID, error) {
	e164, ok := NormalizeE164(number)
	if !ok {
		return ParticipantID{}, ErrInvalidPhone
	}
	return ParticipantID{addr: e164}, nil
}

func ParticipantFromAddress(raw string) (ParticipantID, error) {
	s := strings.TrimSpace(raw)
	if phoneShaped(s) {
		if strings.HasPrefix(s, "+") {
			if e164, ok := NormalizeE164(s); ok {
				return ParticipantID{addr: e164}, nil
			}
			return ParticipantID{}, ErrInvalidParticipantID
		}
		s = digitsOnly(s)
	} else {
		s = strings.Join(strings.Fields(strings.ToLower(s)), "")
	}
	if !validAddress(s) {
		return ParticipantID{}, ErrInvalidParticipantID
	}
	return ParticipantID{addr: s}, nil
}

func ParseParticipantID(s string) (ParticipantID, error) {
	rest, ok := strings.CutPrefix(s, IDPrefix)
	if !ok {
		return ParticipantID{}, ErrInvalidParticipantID
	}
	p, err := ParticipantFromAddress(rest)
	if err != nil || p.addr != rest {
		return ParticipantID{}, ErrInvalidParticipantID
	}
	return p, nil
}

func (p ParticipantID) String() string {
	if p.addr == "" {
		return ""
	}
	return IDPrefix + p.addr
}

func (p ParticipantID) IsZero() bool { return p.addr == "" }

func (p ParticipantID) Phone() (string, bool) {
	if strings.HasPrefix(p.addr, "+") {
		return p.addr, true
	}
	return "", false
}

func (p ParticipantID) MarshalText() ([]byte, error) {
	if p.IsZero() {
		return nil, ErrInvalidParticipantID
	}
	return []byte(p.String()), nil
}

func (p *ParticipantID) UnmarshalText(b []byte) error {
	v, err := ParseParticipantID(string(b))
	if err != nil {
		return err
	}
	*p = v
	return nil
}

func NormalizeE164(s string) (string, bool) {
	s = strings.TrimSpace(s)
	if !strings.HasPrefix(s, "+") || !phoneShaped(s) {
		return "", false
	}
	out := "+" + digitsOnly(s)
	if !canonicalE164(out) {
		return "", false
	}
	return out, true
}

func canonicalE164(s string) bool {
	if s == "" || s[0] != '+' {
		return false
	}
	digits := s[1:]
	if len(digits) < minE164Digits || len(digits) > maxE164Digits || digits[0] == '0' {
		return false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return false
		}
	}
	return true
}

func phoneShaped(s string) bool {
	digits := 0
	for i, r := range s {
		switch {
		case r >= '0' && r <= '9':
			digits++
		case r == '+' && i == 0:
		case r == ' ' || r == '-' || r == '(' || r == ')' || r == '.':
		default:
			return false
		}
	}
	return digits > 0
}

func digitsOnly(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] >= '0' && s[i] <= '9' {
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

func validAddress(s string) bool {
	if s == "" || len(s) > maxAddress || !utf8.ValidString(s) || strings.HasPrefix(s, "+") {
		return false
	}
	for _, r := range s {
		if unicode.IsSpace(r) || unicode.IsControl(r) || !unicode.IsPrint(r) || r == utf8.RuneError {
			return false
		}
	}
	return true
}
