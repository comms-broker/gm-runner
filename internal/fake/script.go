// Package fake is a scripted, network-free stand-in for the Google Messages client that implements engine.Client.
package fake

import (
	"bytes"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
)

const (
	DefaultIntervalMS  = 20
	DefaultPairDelayMS = 50
	maxIntervalMS      = 60_000
	maxDelayMS         = 600_000
	maxRefreshes       = 100
	maxFailures        = 1000
	maxScriptBytes     = 4 << 20
	maxAttachmentBytes = 1 << 20
	maxSteps           = 10_000
)

const (
	OutcomeSent                 = "sent"
	OutcomeRejected             = "rejected"
	OutcomeUnknown              = "unknown"
	OutcomeRecipientUnavailable = "recipient_unavailable"
	OutcomeNotConnected         = "not_connected"
)

const (
	PairSuccess = "success"
	PairTimeout = "timeout"
)

const (
	StopReplaced       = "replaced"
	StopLoggedOut      = "logged_out"
	StopConnectFailure = "connect_failure"
	StopOutdated       = "outdated"
	PhoneUnreachable   = "unreachable"
	PhoneReachable     = "reachable"
)

const (
	FetchCorrupt     = "corrupt"
	FetchGone        = "gone"
	FetchUnavailable = "unavailable"
)

var ErrInvalidScript = errors.New("fake: invalid script")

//go:embed default.json
var defaultScript []byte

type Script struct {
	Account         string      `json:"account,omitempty"`
	NumbersUnknown  bool        `json:"numbers_unknown,omitempty"`
	Paired          bool        `json:"paired,omitempty"`
	IntervalMS      *int        `json:"interval_ms,omitempty"`
	Pair            *PairScript `json:"pair,omitempty"`
	QRRefreshes     int         `json:"qr_refreshes,omitempty"`
	ConnectFailures int         `json:"connect_failures,omitempty"`
	NewerVersion    bool        `json:"newer_version,omitempty"`
	Send            *SendScript `json:"send,omitempty"`
	Pong            bool        `json:"pong,omitempty"`
	Steps           []Step      `json:"steps"`
}

type PairScript struct {
	Outcome string `json:"outcome"`
	DelayMS *int   `json:"delay_ms,omitempty"`
}

type SendScript struct {
	Outcome string `json:"outcome"`
	Code    string `json:"code,omitempty"`
	DelayMS int    `json:"delay_ms,omitempty"`
}

type Step struct {
	Conversation *ConversationStep `json:"conversation,omitempty"`
	Message      *MessageStep      `json:"message,omitempty"`
	Edit         *EditStep         `json:"edit,omitempty"`
	Revoke       *RevokeStep       `json:"revoke,omitempty"`
	Redeliver    *RedeliverStep    `json:"redeliver,omitempty"`
	Disconnect   *struct{}         `json:"disconnect,omitempty"`
	Stop         string            `json:"stop,omitempty"`
	Phone        string            `json:"phone,omitempty"`
	WaitMS       *int              `json:"wait_ms,omitempty"`
}

type ConversationStep struct {
	ID           string            `json:"id"`
	Name         string            `json:"name,omitempty"`
	Group        bool              `json:"group,omitempty"`
	RCS          bool              `json:"rcs,omitempty"`
	Participants []ParticipantStep `json:"participants"`
}

type ParticipantStep struct {
	Address string `json:"address"`
	Name    string `json:"name,omitempty"`
}

type MessageStep struct {
	Chat       string          `json:"chat"`
	ID         string          `json:"id"`
	From       string          `json:"from,omitempty"`
	FromMe     bool            `json:"from_me,omitempty"`
	SendID     string          `json:"send_id,omitempty"`
	Text       string          `json:"text,omitempty"`
	ReplyTo    string          `json:"reply_to,omitempty"`
	TS         *time.Time      `json:"ts,omitempty"`
	Attachment *AttachmentStep `json:"attachment,omitempty"`
}

type AttachmentStep struct {
	MimeType   string `json:"mime_type"`
	Name       string `json:"name,omitempty"`
	DataBase64 string `json:"data_base64"`
	Fetch      string `json:"fetch,omitempty"`
}

type EditStep struct {
	Chat string     `json:"chat"`
	ID   string     `json:"id"`
	Text string     `json:"text"`
	TS   *time.Time `json:"ts,omitempty"`
}

type RevokeStep struct {
	Chat string     `json:"chat"`
	ID   string     `json:"id"`
	TS   *time.Time `json:"ts,omitempty"`
}

type RedeliverStep struct {
	Chat string `json:"chat"`
	ID   string `json:"id"`
}

func ParseScript(b []byte) (*Script, error) {
	if len(b) > maxScriptBytes {
		return nil, fmt.Errorf("%w: larger than %d bytes", ErrInvalidScript, maxScriptBytes)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var s Script
	if err := dec.Decode(&s); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidScript, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: trailing data after the script", ErrInvalidScript)
	}
	if err := s.validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidScript, err)
	}
	return &s, nil
}

func LoadScript(path string) (*Script, error) {
	b, err := os.ReadFile(path) //nolint:gosec // G304: the script path is operator configuration
	if err != nil {
		return nil, err
	}
	return ParseScript(b)
}

func DefaultScript() *Script {
	s, err := ParseScript(defaultScript)
	if err != nil {
		panic(err)
	}
	return s
}

func (s *Script) Interval() int {
	if s.IntervalMS == nil {
		return DefaultIntervalMS
	}
	return *s.IntervalMS
}

func (s *Script) PairDelay() int {
	if s.Pair == nil || s.Pair.DelayMS == nil {
		return DefaultPairDelayMS
	}
	return *s.Pair.DelayMS
}

func (s *Script) PairOutcome() string {
	if s.Pair == nil {
		return PairSuccess
	}
	return s.Pair.Outcome
}

type scriptState struct {
	chats    map[string]*ConversationStep
	messages map[string]string
}

func (s *Script) validate() error {
	if s.Account != "" {
		if e164, ok := engine.NormalizeE164(s.Account); !ok || e164 != s.Account {
			return fmt.Errorf("account %q is not a canonical E.164 number", s.Account)
		}
	}
	if s.IntervalMS != nil && (*s.IntervalMS < 1 || *s.IntervalMS > maxIntervalMS) {
		return fmt.Errorf("interval_ms must be between 1 and %d", maxIntervalMS)
	}
	if err := s.Pair.validate(); err != nil {
		return err
	}
	if s.QRRefreshes < 0 || s.QRRefreshes > maxRefreshes {
		return fmt.Errorf("qr_refreshes must be between 0 and %d", maxRefreshes)
	}
	if s.ConnectFailures < 0 || s.ConnectFailures > maxFailures {
		return fmt.Errorf("connect_failures must be between 0 and %d", maxFailures)
	}
	if err := s.Send.validate(); err != nil {
		return err
	}
	if s.Steps == nil {
		return errors.New("steps is required")
	}
	if len(s.Steps) > maxSteps {
		return fmt.Errorf("at most %d steps", maxSteps)
	}
	st := scriptState{chats: map[string]*ConversationStep{}, messages: map[string]string{}}
	for i := range s.Steps {
		if err := s.Steps[i].validate(&st); err != nil {
			return fmt.Errorf("step %d: %w", i, err)
		}
	}
	return nil
}

func (p *PairScript) validate() error {
	if p == nil {
		return nil
	}
	if p.Outcome != PairSuccess && p.Outcome != PairTimeout {
		return fmt.Errorf("pair.outcome %q is not one of success, timeout", p.Outcome)
	}
	if p.DelayMS != nil && (*p.DelayMS < 1 || *p.DelayMS > maxDelayMS) {
		return fmt.Errorf("pair.delay_ms must be between 1 and %d", maxDelayMS)
	}
	return nil
}

func (s *SendScript) validate() error {
	if s == nil {
		return nil
	}
	switch s.Outcome {
	case OutcomeSent, OutcomeUnknown, OutcomeRecipientUnavailable, OutcomeNotConnected:
		if s.Code != "" {
			return errors.New("send.code is allowed only with the rejected outcome")
		}
	case OutcomeRejected:
		if strings.TrimSpace(s.Code) == "" || len(s.Code) > 64 {
			return errors.New("send.code is required with the rejected outcome")
		}
	default:
		return fmt.Errorf("send.outcome %q is not one of sent, rejected, unknown, recipient_unavailable, not_connected", s.Outcome)
	}
	if s.DelayMS < 0 || s.DelayMS > maxDelayMS {
		return fmt.Errorf("send.delay_ms must be between 0 and %d", maxDelayMS)
	}
	return nil
}

func (s *Step) validate(st *scriptState) error {
	set := 0
	for _, present := range []bool{s.Conversation != nil, s.Message != nil, s.Edit != nil, s.Revoke != nil, s.Redeliver != nil, s.Disconnect != nil, s.Stop != "", s.Phone != "", s.WaitMS != nil} {
		if present {
			set++
		}
	}
	if set != 1 {
		return fmt.Errorf("a step needs exactly one of conversation, message, edit, revoke, redeliver, disconnect, stop, phone, wait_ms, has %d", set)
	}
	switch {
	case s.Conversation != nil:
		return s.Conversation.validate(st)
	case s.Message != nil:
		return s.Message.validate(st)
	case s.Edit != nil:
		if err := knownMessage(st, s.Edit.Chat, s.Edit.ID); err != nil {
			return err
		}
		if strings.TrimSpace(s.Edit.Text) == "" {
			return errors.New("edit.text is required")
		}
		return validTS(s.Edit.TS)
	case s.Revoke != nil:
		if err := knownMessage(st, s.Revoke.Chat, s.Revoke.ID); err != nil {
			return err
		}
		return validTS(s.Revoke.TS)
	case s.Redeliver != nil:
		return knownMessage(st, s.Redeliver.Chat, s.Redeliver.ID)
	case s.Stop != "":
		switch s.Stop {
		case StopReplaced, StopLoggedOut, StopConnectFailure, StopOutdated:
		default:
			return fmt.Errorf("stop %q is not one of replaced, logged_out, connect_failure, outdated", s.Stop)
		}
	case s.Phone != "":
		if s.Phone != PhoneUnreachable && s.Phone != PhoneReachable {
			return fmt.Errorf("phone %q is not one of unreachable, reachable", s.Phone)
		}
	case s.WaitMS != nil:
		if *s.WaitMS < 1 || *s.WaitMS > maxDelayMS {
			return fmt.Errorf("wait_ms must be between 1 and %d", maxDelayMS)
		}
	}
	return nil
}

func validTS(ts *time.Time) error {
	if ts != nil && (ts.IsZero() || ts.Year() < 1970 || ts.Year() > 9999) {
		return errors.New("ts must be a time between 1970 and 9999")
	}
	return nil
}

func knownMessage(st *scriptState, chat, id string) error {
	if st.chats[chat] == nil {
		return fmt.Errorf("chat %q is not declared by an earlier conversation step", chat)
	}
	if got, ok := st.messages[id]; !ok || got != chat {
		return fmt.Errorf("message %q is not an earlier message in chat %q", id, chat)
	}
	return nil
}

func (c *ConversationStep) validate(st *scriptState) error {
	if _, err := engine.NewChatID(c.ID); err != nil {
		return fmt.Errorf("conversation.id %q: %w", c.ID, err)
	}
	if prev := st.chats[c.ID]; prev != nil && prev.Group != c.Group {
		return fmt.Errorf("conversation %q changes between direct and group", c.ID)
	}
	switch {
	case !c.Group && len(c.Participants) != 1:
		return errors.New("a direct conversation needs exactly one other participant")
	case c.Group && len(c.Participants) < 2:
		return errors.New("a group conversation needs at least two other participants")
	}
	seen := map[engine.ParticipantID]bool{}
	for _, p := range c.Participants {
		id, err := engine.ParticipantFromAddress(p.Address)
		if err != nil {
			return fmt.Errorf("participant address %q: %w", p.Address, err)
		}
		if seen[id] {
			return fmt.Errorf("participant %q appears twice", p.Address)
		}
		seen[id] = true
	}
	st.chats[c.ID] = c
	return nil
}

func (m *MessageStep) validate(st *scriptState) error {
	conv := st.chats[m.Chat]
	if conv == nil {
		return fmt.Errorf("chat %q is not declared by an earlier conversation step", m.Chat)
	}
	if m.ID == "" || len(m.ID) > 128 || strings.ContainsAny(m.ID, " \t\r\n") {
		return errors.New("message.id is required and must not contain spaces")
	}
	if _, dup := st.messages[m.ID]; dup {
		return fmt.Errorf("message id %q is used twice", m.ID)
	}
	switch {
	case m.FromMe && m.From != "":
		return errors.New("message.from and message.from_me are exclusive")
	case !m.FromMe && m.From == "":
		return errors.New("message.from is required unless message.from_me is set")
	case !m.FromMe && m.SendID != "":
		return errors.New("message.send_id is allowed only with message.from_me")
	case !m.FromMe:
		if !hasParticipant(conv, m.From) {
			return fmt.Errorf("message.from %q is not a participant of chat %q", m.From, m.Chat)
		}
	}
	if len(m.SendID) > 128 || strings.ContainsAny(m.SendID, " \t\r\n") {
		return errors.New("message.send_id must be at most 128 characters without spaces")
	}
	if m.ReplyTo != "" {
		if _, ok := st.messages[m.ReplyTo]; !ok {
			return fmt.Errorf("message.reply_to %q is not an earlier message", m.ReplyTo)
		}
	}
	if strings.TrimSpace(m.Text) == "" && m.Attachment == nil {
		return errors.New("a message needs text or an attachment")
	}
	if m.Attachment != nil {
		if err := m.Attachment.validate(); err != nil {
			return err
		}
	}
	if err := validTS(m.TS); err != nil {
		return err
	}
	st.messages[m.ID] = m.Chat
	return nil
}

func hasParticipant(c *ConversationStep, address string) bool {
	want, err := engine.ParticipantFromAddress(address)
	if err != nil {
		return false
	}
	for _, p := range c.Participants {
		if id, err := engine.ParticipantFromAddress(p.Address); err == nil && id == want {
			return true
		}
	}
	return false
}

func (a *AttachmentStep) validate() error {
	if !strings.Contains(a.MimeType, "/") || len(a.MimeType) > 127 || strings.ContainsAny(a.MimeType, " \t\r\n") {
		return fmt.Errorf("attachment.mime_type %q is not a media type", a.MimeType)
	}
	data, err := base64.StdEncoding.DecodeString(a.DataBase64)
	if err != nil || len(data) == 0 || len(data) > maxAttachmentBytes {
		return fmt.Errorf("attachment.data_base64 must be standard base64 of 1 to %d bytes", maxAttachmentBytes)
	}
	switch a.Fetch {
	case "", FetchCorrupt, FetchGone, FetchUnavailable:
	default:
		return fmt.Errorf("attachment.fetch %q is not one of corrupt, gone, unavailable", a.Fetch)
	}
	return nil
}

func (a *AttachmentStep) data() []byte {
	data, _ := base64.StdEncoding.DecodeString(a.DataBase64)
	return data
}
