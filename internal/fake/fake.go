package fake

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/safego"
)

const (
	sessionVersion = 1
	selfKey        = "self"
	pingPrefix     = "ping"
	pongDelay      = 300 * time.Millisecond
)

var (
	ErrNotPaired        = errors.New("fake: no session is paired")
	ErrConnectFailure   = errors.New("fake: scripted connect failure")
	ErrUnknownMedia     = errors.New("fake: unknown attachment")
	ErrCorruptMedia     = errors.New("fake: the attachment failed its integrity check")
	ErrMediaUnavailable = errors.New("fake: the attachment is not available right now")
	ErrBadSession       = errors.New("fake: unreadable session")
	errSuperseded       = errors.New("fake: a newer connection superseded this one")
)

var pairingEmojis = []string{"🦊", "🐢", "🌵", "🎈", "🔑", "🧭"}

type Options struct {
	Owner   string
	Session []byte
}

type session struct {
	Version int      `json:"v"`
	Fake    bool     `json:"fake"`
	Account string   `json:"account"`
	Numbers []string `json:"numbers,omitempty"`
	Script  string   `json:"script,omitempty"`
	Cursor  int      `json:"cursor,omitempty"`
}

type Client struct {
	script  *Script
	digest  string
	account string
	media   map[string]mediaFixture

	mu        sync.Mutex
	handler   func(engine.Event) bool
	paired    bool
	numbers   []string
	cursor    int
	connects  int
	conn      *connection
	pairEpoch uint64
	sent      int
	outdated  bool
	chats     map[string]*ConversationStep
}

type mediaFixture struct {
	key   []byte
	data  []byte
	fetch string
}

type connection struct {
	epoch  uint64
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

var _ engine.Client = (*Client)(nil)

func New(s *Script, o Options) (*Client, error) {
	if s == nil {
		s = DefaultScript()
	}
	account := s.Account
	if account == "" {
		e164, ok := engine.NormalizeE164(o.Owner)
		if !ok {
			return nil, fmt.Errorf("fake: the script has no account and the owner %w", engine.ErrInvalidOwner)
		}
		account = e164
	}
	digest, err := scriptDigest(s)
	if err != nil {
		return nil, err
	}
	c := &Client{script: s, digest: digest, account: account, media: map[string]mediaFixture{}, chats: map[string]*ConversationStep{}}
	for _, step := range s.Steps {
		if step.Conversation != nil {
			c.chats[step.Conversation.ID] = step.Conversation
		}
		if m := step.Message; m != nil && m.Attachment != nil {
			id := mediaID(m.ID)
			c.media[id] = mediaFixture{key: mediaKey(id), data: m.Attachment.data(), fetch: m.Attachment.Fetch}
		}
	}
	switch {
	case o.Session != nil:
		var sess session
		if err := json.Unmarshal(o.Session, &sess); err != nil || sess.Version != sessionVersion || !sess.Fake {
			return nil, ErrBadSession
		}
		if e164, ok := engine.NormalizeE164(sess.Account); !ok || e164 != sess.Account {
			return nil, ErrBadSession
		}
		c.paired, c.account, c.numbers = true, sess.Account, sess.Numbers
		if sess.Script == digest {
			c.cursor = min(max(sess.Cursor, 0), len(s.Steps))
		}
	case s.Paired:
		c.paired = true
		if !s.NumbersUnknown {
			c.numbers = []string{account}
		}
	}
	return c, nil
}

func scriptDigest(s *Script) (string, error) {
	b, err := json.Marshal(s.Steps)
	if err != nil {
		return "", fmt.Errorf("fake: digest of the script: %w", err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8]), nil
}

func mediaID(messageID string) string { return "fake-media-" + messageID }

func mediaKey(id string) []byte {
	sum := sha256.Sum256([]byte("fake-media-key:" + id))
	return sum[:]
}

func (c *Client) Paired() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.paired
}

func (c *Client) Numbers() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.numbers)
}

func (c *Client) Session() ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.paired {
		return nil, nil
	}
	return json.Marshal(session{Version: sessionVersion, Fake: true, Account: c.account, Numbers: c.numbers, Script: c.digest, Cursor: c.cursor})
}

func (c *Client) OnEvent(handler func(engine.Event) bool) func() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.handler = handler
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.handler = nil
	}
}

func (c *Client) emit(ev engine.Event) bool {
	c.mu.Lock()
	h := c.handler
	c.mu.Unlock()
	if h == nil {
		return false
	}
	return h(ev)
}

func (c *Client) interval() time.Duration {
	return time.Duration(c.script.Interval()) * time.Millisecond
}

func pause(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (c *Client) Connect(ctx context.Context, epoch uint64) error {
	c.Disconnect()
	c.mu.Lock()
	if !c.paired {
		c.mu.Unlock()
		return ErrNotPaired
	}
	c.connects++
	failing := c.connects <= c.script.ConnectFailures
	outdated := c.outdated && !c.script.NewerVersion
	c.mu.Unlock()
	if !pause(ctx, c.interval()) {
		return ctx.Err()
	}
	switch {
	case failing:
		return ErrConnectFailure
	case outdated:
		return engine.ErrClientOutdated
	}
	connCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	conn := &connection{epoch: epoch, ctx: connCtx, cancel: cancel, done: make(chan struct{})}
	c.mu.Lock()
	if c.conn != nil || !c.paired {
		c.mu.Unlock()
		cancel()
		return errSuperseded
	}
	c.conn, c.outdated = conn, false
	c.mu.Unlock()
	safego.Go("fake.play", func() { c.play(connCtx, conn) })
	return nil
}

func (c *Client) Disconnect() {
	c.mu.Lock()
	conn := c.conn
	c.conn = nil
	c.mu.Unlock()
	if conn != nil {
		conn.cancel()
		<-conn.done
	}
}

func (c *Client) current(conn *connection) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn == conn
}

func (c *Client) play(ctx context.Context, conn *connection) {
	defer close(conn.done)
	if !c.script.NumbersUnknown {
		c.learn()
		c.emit(engine.SelfNumbers{Epoch: conn.epoch, Numbers: []string{c.account}, Complete: true})
	}
	for {
		if !pause(ctx, c.interval()) || !c.current(conn) {
			return
		}
		c.mu.Lock()
		if c.cursor >= len(c.script.Steps) {
			c.mu.Unlock()
			<-ctx.Done()
			return
		}
		step := c.script.Steps[c.cursor]
		c.mu.Unlock()
		advance, more := c.perform(ctx, conn, step)
		if advance && c.advance(conn, false) {
			c.emit(engine.SessionChanged{})
		}
		if !more {
			return
		}
	}
}

func (c *Client) advance(conn *connection, drop bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != conn {
		return false
	}
	c.cursor++
	if drop {
		c.conn = nil
	}
	return true
}

func (c *Client) learn() {
	c.mu.Lock()
	changed := !slices.Contains(c.numbers, c.account)
	if changed {
		c.numbers = append(c.numbers, c.account)
	}
	c.mu.Unlock()
	if changed {
		c.emit(engine.SessionChanged{})
	}
}

func (c *Client) perform(ctx context.Context, conn *connection, step Step) (advance, more bool) {
	switch {
	case step.Conversation != nil:
		return c.deliver(c.conversation(step.Conversation))
	case step.Message != nil:
		return c.deliver(c.message(step.Message))
	case step.Edit != nil:
		return c.deliver(c.edit(step.Edit))
	case step.Revoke != nil:
		return c.deliver(c.revoke(step.Revoke))
	case step.Redeliver != nil:
		m := c.message(c.findMessage(step.Redeliver.ID))
		m.Redelivered = true
		return c.deliver(m)
	case step.Disconnect != nil:
		if c.advance(conn, true) {
			c.emit(engine.SessionChanged{})
		}
		conn.cancel()
		c.emit(engine.Disconnected{Epoch: conn.epoch})
		return false, false
	case step.Stop != "":
		if c.advance(conn, false) {
			c.mu.Lock()
			c.outdated = step.Stop == StopOutdated
			c.mu.Unlock()
			c.emit(engine.SessionChanged{})
		}
		c.emit(stopEvent(step.Stop, conn.epoch))
		return false, false
	case step.Phone == PhoneUnreachable:
		c.emit(engine.PhoneUnreachable{Epoch: conn.epoch})
	case step.Phone == PhoneReachable:
		c.emit(engine.PhoneReachable{Epoch: conn.epoch})
	case step.WaitMS != nil:
		if !pause(ctx, time.Duration(*step.WaitMS)*time.Millisecond) {
			return false, false
		}
	}
	return true, true
}

func (c *Client) deliver(ev engine.Event) (advance, more bool) {
	if c.emit(ev) {
		return true, true
	}
	return false, false
}

func stopEvent(reason string, epoch uint64) engine.Event {
	switch reason {
	case StopReplaced:
		return engine.Replaced{Epoch: epoch}
	case StopLoggedOut:
		return engine.LoggedOut{Epoch: epoch}
	case StopOutdated:
		return engine.Outdated{Epoch: epoch}
	}
	return engine.ConnectFailure{Epoch: epoch}
}

func mustChat(id string) engine.ChatID {
	chat, err := engine.NewChatID(id)
	if err != nil {
		panic(err)
	}
	return chat
}

func mustParticipant(address string) engine.ParticipantID {
	p, err := engine.ParticipantFromAddress(address)
	if err != nil {
		panic(err)
	}
	return p
}

func participantKey(i int) string { return "p" + strconv.Itoa(i+1) }

func (c *Client) conversation(s *ConversationStep) engine.Conversation {
	conv := engine.Conversation{Chat: mustChat(s.ID), Name: s.Name, Group: s.Group, Protocol: engine.ProtocolSMS}
	if s.RCS {
		conv.Protocol = engine.ProtocolRCS
	}
	self := engine.Participant{Key: selfKey, Self: true}
	if !c.script.NumbersUnknown {
		self.ID = mustParticipant(c.account)
	}
	conv.Participants = append(conv.Participants, self)
	for i, p := range s.Participants {
		conv.Participants = append(conv.Participants, engine.Participant{ID: mustParticipant(p.Address), Key: participantKey(i), Name: p.Name})
	}
	return conv
}

func (c *Client) sender(chat, from string, fromMe bool) (engine.ParticipantID, string) {
	if fromMe {
		if c.script.NumbersUnknown {
			return engine.ParticipantID{}, selfKey
		}
		return mustParticipant(c.account), selfKey
	}
	id := mustParticipant(from)
	for i, p := range c.chats[chat].Participants {
		if mustParticipant(p.Address) == id {
			return id, participantKey(i)
		}
	}
	return id, ""
}

func fingerprint(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return fmt.Sprintf("%x", h.Sum(nil)[:8])
}

func (c *Client) protocol(chat string) engine.Protocol {
	if c.chats[chat].RCS {
		return engine.ProtocolRCS
	}
	return engine.ProtocolSMS
}

func (c *Client) message(s *MessageStep) engine.Message {
	sender, key := c.sender(s.Chat, s.From, s.FromMe)
	m := engine.Message{
		Chat: mustChat(s.Chat), ID: s.ID, Sender: sender, SenderKey: key, FromMe: s.FromMe, Timestamp: stamp(s.TS),
		Protocol: c.protocol(s.Chat), Text: s.Text, ReplyTo: s.ReplyTo,
	}
	if s.SendID != "" {
		m.SendID = engine.WireID(s.SendID)
	}
	media := ""
	if a := s.Attachment; a != nil {
		id := mediaID(s.ID)
		fixture := c.media[id]
		kind := engine.MediaKindFromMime(a.MimeType)
		desc, err := engine.NewMedia(id, fixture.key, a.MimeType, int64(len(fixture.data)), kind)
		if err != nil {
			panic(err)
		}
		m.Attachments = []engine.Attachment{{Kind: kind, MimeType: a.MimeType, Size: int64(len(fixture.data)), Name: a.Name, Media: desc}}
		if m.Protocol == engine.ProtocolSMS {
			m.Protocol = engine.ProtocolMMS
		}
		media = id
	}
	m.Fingerprint = fingerprint(s.Text, media)
	return m
}

func stamp(ts *time.Time) time.Time {
	if ts == nil {
		return time.Now().UTC()
	}
	return ts.UTC()
}

func (c *Client) edit(s *EditStep) engine.Edit {
	orig := c.findMessage(s.ID)
	sender, key := c.sender(orig.Chat, orig.From, orig.FromMe)
	return engine.Edit{
		Chat: mustChat(s.Chat), ID: s.ID, Sender: sender, SenderKey: key, FromMe: orig.FromMe, Timestamp: stamp(s.TS),
		Text: s.Text, Fingerprint: fingerprint(s.Text, ""),
	}
}

func (c *Client) revoke(s *RevokeStep) engine.Revoke {
	orig := c.findMessage(s.ID)
	sender, key := c.sender(orig.Chat, orig.From, orig.FromMe)
	return engine.Revoke{Chat: mustChat(s.Chat), ID: s.ID, Sender: sender, SenderKey: key, FromMe: orig.FromMe, Timestamp: stamp(s.TS)}
}

func (c *Client) findMessage(id string) *MessageStep {
	for _, step := range c.script.Steps {
		if step.Message != nil && step.Message.ID == id {
			return step.Message
		}
	}
	panic("fake: validated script references an unknown message")
}

func (c *Client) pairing(ctx context.Context, epoch uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.paired {
		return engine.ErrAlreadyPaired
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	c.pairEpoch = epoch
	return nil
}

func qrPayload() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return "fake-qr:" + hex.EncodeToString(b[:])
}

func pairingEmoji() string {
	n, err := rand.Int(rand.Reader, big.NewInt(int64(len(pairingEmojis))))
	if err != nil {
		return pairingEmojis[0]
	}
	return pairingEmojis[n.Int64()]
}

func (c *Client) PairQR(ctx context.Context, epoch uint64) (string, time.Time, error) {
	if err := c.pairing(ctx, epoch); err != nil {
		return "", time.Time{}, err
	}
	refreshes := c.script.QRRefreshes
	step := time.Duration(c.script.PairDelay()) * time.Millisecond / time.Duration(refreshes+1)
	safego.Go("fake.pair", func() {
		for range refreshes {
			if !pause(ctx, step) {
				return
			}
			c.emit(engine.PairingQR{Epoch: epoch, Payload: qrPayload(), ExpiresAt: time.Now().Add(step)})
		}
		if pause(ctx, step) {
			c.finish(ctx, epoch)
		}
	})
	return qrPayload(), time.Now().Add(step), nil
}

func (c *Client) PairGoogle(ctx context.Context, epoch uint64, cookies map[string]string) (string, error) {
	if len(cookies) == 0 {
		return "", engine.ErrInvalidCookies
	}
	if err := c.pairing(ctx, epoch); err != nil {
		return "", err
	}
	delay := time.Duration(c.script.PairDelay()) * time.Millisecond
	safego.Go("fake.pair", func() {
		if pause(ctx, delay) {
			c.finish(ctx, epoch)
		}
	})
	return pairingEmoji(), nil
}

func (c *Client) finish(ctx context.Context, epoch uint64) {
	if c.script.PairOutcome() == PairTimeout {
		c.emit(engine.PairingFailed{Epoch: epoch, Reason: engine.RejectTimeout})
		return
	}
	c.commit(ctx, epoch)
}

func (c *Client) commit(ctx context.Context, epoch uint64) {
	c.mu.Lock()
	if c.paired || c.pairEpoch != epoch || ctx.Err() != nil {
		c.mu.Unlock()
		return
	}
	c.paired, c.numbers, c.cursor, c.connects = true, nil, 0, 0
	c.mu.Unlock()
	c.emit(engine.SessionChanged{})
	c.emit(engine.Paired{Epoch: epoch})
}

func (c *Client) Logout(context.Context) error {
	c.Wipe()
	return nil
}

func (c *Client) Wipe() {
	c.Disconnect()
	c.mu.Lock()
	was := c.paired
	c.paired, c.numbers = false, nil
	c.mu.Unlock()
	if was {
		c.emit(engine.SessionChanged{})
	}
}

func (c *Client) Detach() func(context.Context) error {
	c.Wipe()
	return func(ctx context.Context) error { return ctx.Err() }
}

func (c *Client) Send(ctx context.Context, req engine.SendRequest) (engine.Sent, error) {
	outcome, code, delay := OutcomeSent, "", 0
	if s := c.script.Send; s != nil {
		outcome, code, delay = s.Outcome, s.Code, s.DelayMS
	}
	c.mu.Lock()
	conn := c.conn
	conv := c.chats[req.Chat.ConversationID()]
	c.mu.Unlock()
	if conn == nil {
		return engine.Sent{}, engine.ErrNotConnected
	}
	if conv == nil {
		return engine.Sent{}, engine.ErrRecipientUnavailable
	}
	if delay > 0 && !pause(ctx, time.Duration(delay)*time.Millisecond) {
		return engine.Sent{}, engine.ErrOutcomeUnknown
	}
	switch outcome {
	case OutcomeRejected:
		return engine.Sent{}, &engine.RejectedError{Code: code}
	case OutcomeUnknown:
		return engine.Sent{}, engine.ErrOutcomeUnknown
	case OutcomeRecipientUnavailable:
		return engine.Sent{}, engine.ErrRecipientUnavailable
	case OutcomeNotConnected:
		return engine.Sent{}, engine.ErrNotConnected
	}
	c.mu.Lock()
	c.sent++
	echoID := fmt.Sprintf("fake-sent-%d", c.sent)
	c.mu.Unlock()
	now := time.Now().UTC()
	sender, key := c.sender(conv.ID, "", true)
	protocol := c.protocol(conv.ID)
	echo := engine.Message{
		Chat: req.Chat, ID: echoID, SendID: req.ID, Sender: sender, SenderKey: key, FromMe: true, Timestamp: now,
		Protocol: protocol, Text: req.Text, ReplyTo: req.ReplyTo, Fingerprint: fingerprint(req.Text, ""),
	}
	safego.Go("fake.echo", func() {
		if c.current(conn) {
			c.emit(echo)
		}
	})
	if c.script.Pong && strings.HasPrefix(req.Text, pingPrefix) {
		safego.Go("fake.pong", func() { c.pong(conn, conv, req) })
	}
	return engine.Sent{ID: req.ID, Chat: req.Chat, Timestamp: now}, nil
}

func (c *Client) pong(conn *connection, conv *ConversationStep, req engine.SendRequest) {
	if !pause(conn.ctx, pongDelay) || !c.current(conn) {
		return
	}
	sender, key := c.sender(conv.ID, conv.Participants[0].Address, false)
	text := "pong: " + req.Text
	c.emit(engine.Message{
		Chat: req.Chat, ID: "fake-pong-" + req.ID, Sender: sender, SenderKey: key, Timestamp: time.Now().UTC(),
		Protocol: c.protocol(conv.ID), Text: text, Fingerprint: fingerprint(text, ""),
	})
}

func (c *Client) FetchMedia(ctx context.Context, m engine.Media) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	fixture, ok := c.media[m.ID()]
	if !ok || !bytes.Equal(fixture.key, m.Key()) || fixture.fetch == FetchGone {
		return nil, ErrUnknownMedia
	}
	switch fixture.fetch {
	case FetchUnavailable:
		return nil, ErrMediaUnavailable
	case FetchCorrupt:
		half := fixture.data[:len(fixture.data)/2]
		return io.NopCloser(io.MultiReader(bytes.NewReader(half), errReader{ErrCorruptMedia})), nil
	}
	return io.NopCloser(bytes.NewReader(fixture.data)), nil
}

type errReader struct{ err error }

func (r errReader) Read([]byte) (int, error) { return 0, r.err }
