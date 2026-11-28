package gm

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/util/exhttp"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/safego"
)

const (
	QRRefreshInterval = 30 * time.Second
	PairSettleDelay   = 2 * time.Second
	ConnectTimeout    = 90 * time.Second
	DatabaseSyncLimit = time.Hour
	RefetchTimeout    = 30 * time.Second
	maxFingerprints   = 8192
	maxConversations  = 2048
	maxRefetch        = 256
)

var (
	ErrNotPaired  = errors.New("gm: no session is paired")
	errSuperseded = errors.New("gm: a newer connection superseded this one")
)

type Options struct {
	Session   []byte
	Logger    *slog.Logger
	Transport http.RoundTripper
}

type Client struct {
	log      *slog.Logger
	settings exhttp.ClientSettings
	base     http.RoundTripper

	mu       sync.Mutex
	auth     *libgm.AuthData
	numbers  []string
	handler  func(engine.Event) bool
	conn     *connection
	pair     *pairing
	pairedAt time.Time
	dbSync   time.Time
	seen     *boundedMap[seenMessage]
	convs    *boundedMap[*gmproto.Conversation]
	stale    *boundedMap[struct{}]
	delivery sync.Mutex
}

type connection struct {
	epoch  uint64
	cli    *libgm.Client
	gate   *ackGate
	poll   *poller
	google bool
	ready  chan error
	once   sync.Once
}

func (cn *connection) close() {
	cn.gate.taint()
	cn.poll.close()
}

type pairing struct {
	epoch uint64
	cli   *libgm.Client
	poll  *poller
}

var _ engine.Client = (*Client)(nil)

func New(o Options) (*Client, error) {
	log := o.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	c := &Client{log: log, settings: exhttp.SensibleClientSettings, seen: newBoundedMap[seenMessage](maxFingerprints), convs: newBoundedMap[*gmproto.Conversation](maxConversations), stale: newBoundedMap[struct{}](maxRefetch)}
	c.base = o.Transport
	if c.base == nil {
		c.base = c.settings.Configure(&http.Transport{})
	}
	if o.Session != nil {
		auth, numbers, err := decodeSession(o.Session)
		if err != nil {
			return nil, err
		}
		c.auth, c.numbers = auth, numbers
	}
	return c, nil
}

func (c *Client) newLibgm(auth *libgm.AuthData) (*libgm.Client, *ackGate) {
	return c.newLibgmPoller(auth, nil)
}

func (c *Client) newLibgmPoller(auth *libgm.AuthData, poll *poller) (*libgm.Client, *ackGate) {
	gate := newAckGate(c.base, poll)
	settings := c.settings
	settings.TransportOverride = func(exhttp.ClientSettings) http.RoundTripper { return gate }
	cli := libgm.NewClient(auth, nil, newLibgmLogger(c.log), settings)
	if poll != nil {
		poll.cli = cli
	}
	return cli, gate
}

func (c *Client) Paired() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.auth != nil
}

func (c *Client) Numbers() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.numbers)
}

func (c *Client) Session() ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return encodeSession(c.auth, c.numbers)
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

func (c *Client) current(cn *connection) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn == cn
}

func (c *Client) Connect(ctx context.Context, epoch uint64) error {
	c.Disconnect()
	c.mu.Lock()
	auth, settle := c.auth, time.Until(c.pairedAt.Add(PairSettleDelay))
	c.mu.Unlock()
	if auth == nil {
		return ErrNotPaired
	}
	if settle > 0 && !wait(ctx, settle) {
		return ctx.Err()
	}
	cn := &connection{epoch: epoch, google: auth.IsGoogleAccount(), ready: make(chan error, 1), poll: newPoller(true)}
	cn.cli, cn.gate = c.newLibgmPoller(auth, cn.poll)
	cn.cli.SetEventHandler(func(evt any) { c.onLibgm(cn, evt) })
	c.mu.Lock()
	if c.conn != nil || c.auth != auth {
		c.mu.Unlock()
		return errSuperseded
	}
	c.conn = cn
	c.mu.Unlock()
	if err := cn.cli.FetchConfig(ctx); err != nil {
		c.log.Warn("fetching the web client configuration failed", slog.String("event", "config_failed"), slog.Any("error", err))
	}
	if err := ctx.Err(); err != nil {
		c.drop(cn)
		return err
	}
	if err := cn.poll.start(func() error { return cn.cli.Connect(ctx) }); err != nil {
		c.drop(cn)
		if errors.Is(err, errSuperseded) || ctx.Err() != nil || cn.poll.isClosed() {
			return errors.Join(errSuperseded, ctx.Err())
		}
		return connectError(err)
	}
	timer := time.NewTimer(ConnectTimeout)
	defer timer.Stop()
	var err error
	select {
	case err = <-cn.ready:
	case <-ctx.Done():
		err = ctx.Err()
	case <-timer.C:
		err = errListenFailed
	}
	if err == nil && !c.current(cn) {
		err = errSuperseded
	}
	if err != nil {
		c.drop(cn)
		return err
	}
	safego.Go("gm.refetch", func() { c.refetch(ctx, cn) })
	return nil
}

func (c *Client) refetch(ctx context.Context, cn *connection) {
	for _, id := range c.stale.keys() {
		if ctx.Err() != nil || !c.current(cn) || cn.gate.isTainted() {
			return
		}
		fctx, cancel := context.WithTimeout(ctx, RefetchTimeout)
		conv, err := cn.cli.GetConversation(fctx, id)
		cancel()
		switch {
		case err != nil:
			continue
		case conv.GetConversationID() != id:
			c.stale.delete(id)
			continue
		}
		c.onConversation(cn, conv)
	}
}

func wait(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (c *Client) drop(cn *connection) {
	c.mu.Lock()
	if c.conn == cn {
		c.conn = nil
	}
	c.mu.Unlock()
	cn.close()
}

func (c *Client) Disconnect() {
	c.mu.Lock()
	cn := c.conn
	c.conn = nil
	c.mu.Unlock()
	if cn != nil {
		cn.close()
	}
}

func (cn *connection) settle(err error) bool {
	settled := false
	cn.once.Do(func() {
		cn.ready <- err
		settled = true
	})
	return settled
}

func (c *Client) onLibgm(cn *connection, evt any) {
	_ = safego.Call("gm.event", func() error {
		c.dispatch(cn, evt)
		return nil
	})
}

func (c *Client) dispatch(cn *connection, evt any) {
	if !c.current(cn) {
		cn.gate.taint()
		if conv, ok := evt.(*gmproto.Conversation); ok && conv.GetConversationID() != "" {
			c.stale.put(conv.GetConversationID(), struct{}{})
		}
		return
	}
	switch e := evt.(type) {
	case *gmproto.Conversation:
		c.onConversation(cn, e)
		return
	case *libgm.WrappedMessage:
		c.onMessage(cn, e)
		return
	case *gmproto.Settings:
		numbers, complete := selfNumbersFromSettings(e)
		c.learn(cn, numbers, complete)
		return
	case *gmproto.UserAlertEvent:
		switch e.GetAlertType() {
		case gmproto.AlertType_MOBILE_DATABASE_SYNC_STARTED:
			c.setDatabaseSync(true)
			return
		case gmproto.AlertType_MOBILE_DATABASE_SYNC_COMPLETE:
			c.setDatabaseSync(false)
			return
		}
	}
	effect, ev := translateStatus(evt, cn.epoch, cn.google)
	switch effect {
	case effectOpened:
		cn.settle(nil)
	case effectEmit:
		c.emit(ev)
	case effectFail:
		cn.gate.taint()
		if !cn.settle(openError(ev, eventCause(evt))) {
			c.emit(ev)
		}
	}
}

func (c *Client) deliver(cn *connection, ev engine.Event) bool {
	c.delivery.Lock()
	defer c.delivery.Unlock()
	if !c.current(cn) || cn.gate.isTainted() {
		cn.gate.taint()
		return false
	}
	if !c.emit(ev) {
		cn.gate.taint()
		return false
	}
	return true
}

func (c *Client) onConversation(cn *connection, conv *gmproto.Conversation) {
	c.convs.put(conv.GetConversationID(), conv)
	c.learn(cn, selfNumbersFromConversation(conv), false)
	ev, ok := convertConversation(conv)
	switch {
	case !ok:
		c.emit(engine.Dropped{Reason: engine.DropInvalid})
	case c.deliver(cn, ev):
		c.stale.delete(conv.GetConversationID())
	default:
		c.stale.put(conv.GetConversationID(), struct{}{})
	}
}

func (c *Client) setDatabaseSync(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dbSync = time.Time{}
	if on {
		c.dbSync = time.Now()
	}
}

func (c *Client) syncingDatabase() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.dbSync.IsZero() && time.Since(c.dbSync) < DatabaseSyncLimit
}

func (c *Client) onMessage(cn *connection, m *libgm.WrappedMessage) {
	status := m.GetMessageStatus().GetStatus()
	if status == gmproto.MessageStatusType_MESSAGE_DELETED && c.syncingDatabase() {
		c.emit(engine.Dropped{Reason: engine.DropResync})
		return
	}
	if classify(status) == classSkip {
		c.emit(engine.Dropped{Reason: engine.DropStatus})
		return
	}
	conv, _ := c.convs.get(m.GetConversationID())
	chat, err := engine.NewChatID(m.GetConversationID())
	if err != nil || m.GetMessageID() == "" {
		c.emit(engine.Dropped{Reason: engine.DropInvalid})
		return
	}
	key := messageKey(chat, m.GetMessageID())
	prev, _ := c.seen.get(key)
	ev, seen, ok := convertMessage(m.Message, conv, m.IsOld, prev)
	if !ok {
		return
	}
	if c.deliver(cn, ev) && seen.fp != "" {
		c.seen.put(key, seen)
	}
}

func (c *Client) learn(cn *connection, found []string, complete bool) {
	if len(found) == 0 {
		return
	}
	c.mu.Lock()
	merged, changed := mergeNumbers(c.numbers, found)
	changed = changed && c.auth != nil
	if changed {
		c.numbers = merged
	}
	c.mu.Unlock()
	if changed {
		c.emit(engine.SessionChanged{})
	}
	c.emit(engine.SelfNumbers{Epoch: cn.epoch, Numbers: slices.Clone(found), Complete: complete})
}

func (c *Client) beginPairing(epoch uint64, cli *libgm.Client, poll *poller) (*pairing, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.auth != nil {
		return nil, engine.ErrAlreadyPaired
	}
	p := &pairing{epoch: epoch, cli: cli, poll: poll}
	c.pair = p
	return p, nil
}

func (c *Client) commit(ctx context.Context, p *pairing, auth *libgm.AuthData) {
	c.mu.Lock()
	ok := c.pair == p && c.auth == nil && ctx.Err() == nil
	if ok {
		c.auth, c.numbers, c.pair, c.pairedAt, c.dbSync = auth, nil, nil, time.Now(), time.Time{}
		c.seen.reset()
		c.convs.reset()
		c.stale.reset()
	}
	c.mu.Unlock()
	p.poll.close()
	if ok {
		c.emit(engine.SessionChanged{})
		c.emit(engine.Paired{Epoch: p.epoch})
	}
}

func (c *Client) abandon(p *pairing) {
	c.mu.Lock()
	if c.pair == p {
		c.pair = nil
	}
	c.mu.Unlock()
	p.poll.close()
}

func (c *Client) PairQR(ctx context.Context, epoch uint64) (string, time.Time, error) {
	auth := libgm.NewAuthData()
	poll := newPoller(false)
	cli, _ := c.newLibgmPoller(auth, poll)
	cli.SetEventHandler(func(any) {})
	done := make(chan struct{}, 1)
	callback := func(*gmproto.PairedData) {
		select {
		case done <- struct{}{}:
		default:
		}
	}
	cli.PairCallback.Store(&callback)
	p, err := c.beginPairing(epoch, cli, poll)
	if err != nil {
		return "", time.Time{}, err
	}
	if err := cli.FetchConfig(ctx); err != nil {
		c.abandon(p)
		return "", time.Time{}, err
	}
	qr, err := cli.StartLogin(ctx)
	if err != nil {
		c.abandon(p)
		return "", time.Time{}, err
	}
	safego.Go("gm.pair_qr", func() {
		ticker := time.NewTicker(QRRefreshInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				c.abandon(p)
				return
			case <-done:
				c.commit(ctx, p, auth)
				return
			case <-ticker.C:
				next, err := cli.RefreshPhoneRelay()
				if err != nil {
					c.log.Warn("refreshing the pairing QR code failed", slog.String("event", "qr_refresh_failed"), slog.Any("error", err))
					continue
				}
				c.emit(engine.PairingQR{Epoch: epoch, Payload: next, ExpiresAt: time.Now().Add(QRRefreshInterval)})
			}
		}
	})
	return qr, time.Now().Add(QRRefreshInterval), nil
}

func (c *Client) PairGoogle(ctx context.Context, epoch uint64, cookies map[string]string) (string, error) {
	if len(cookies) == 0 {
		return "", engine.ErrInvalidCookies
	}
	auth := libgm.NewAuthData()
	auth.SetCookies(maps.Clone(cookies))
	poll := newPoller(false)
	cli, _ := c.newLibgmPoller(auth, poll)
	cli.SetEventHandler(func(any) {})
	p, err := c.beginPairing(epoch, cli, poll)
	if err != nil {
		return "", err
	}
	if err := cli.FetchConfig(ctx); err != nil {
		c.abandon(p)
		return "", err
	}
	emoji, session, err := cli.StartGaiaPairing(ctx, ctx)
	if err != nil {
		c.abandon(p)
		return "", err
	}
	safego.Go("gm.pair_google", func() {
		if _, err := cli.FinishGaiaPairing(ctx, session); err != nil {
			c.abandon(p)
			if ctx.Err() == nil {
				c.emit(engine.PairingFailed{Epoch: epoch, Reason: pairingFailure(err)})
			}
			return
		}
		c.commit(ctx, p, auth)
	})
	return emoji, nil
}

func (c *Client) Logout(ctx context.Context) error {
	c.mu.Lock()
	auth := c.auth
	var cli *libgm.Client
	if c.conn != nil {
		cli = c.conn.cli
	}
	c.mu.Unlock()
	if auth == nil {
		return nil
	}
	if cli == nil {
		cli, _ = c.newLibgm(auth)
	}
	if err := unpair(ctx, cli, auth); err != nil && !credentialError(err) {
		return err
	}
	c.Wipe()
	return nil
}

func unpair(ctx context.Context, cli *libgm.Client, auth *libgm.AuthData) error {
	if auth.IsGoogleAccount() {
		return cli.Unpair(ctx)
	}
	_, err := cli.UnpairBugle()
	return err
}

func (c *Client) Wipe() { c.wipe() }

func (c *Client) Detach() func(context.Context) error {
	auth := c.wipe()
	return func(ctx context.Context) error {
		if auth == nil {
			return nil
		}
		cli, _ := c.newLibgm(auth)
		if err := unpair(ctx, cli, auth); err != nil && !credentialError(err) {
			return err
		}
		return nil
	}
}

func (c *Client) wipe() *libgm.AuthData {
	c.Disconnect()
	c.mu.Lock()
	auth := c.auth
	c.auth, c.numbers, c.dbSync = nil, nil, time.Time{}
	c.seen.reset()
	c.convs.reset()
	c.stale.reset()
	c.mu.Unlock()
	if auth != nil {
		c.emit(engine.SessionChanged{})
	}
	return auth
}

func (c *Client) liveClient() (*libgm.Client, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return nil, false
	}
	return c.conn.cli, true
}

func (c *Client) Send(ctx context.Context, req engine.SendRequest) (engine.Sent, error) {
	cli, ok := c.liveClient()
	if !ok {
		return engine.Sent{}, engine.ErrNotConnected
	}
	convID := req.Chat.ConversationID()
	conv, cached := c.convs.get(convID)
	if !cached {
		fetched, err := cli.GetConversation(ctx, convID)
		if err != nil {
			return engine.Sent{}, lookupOutcome(err)
		}
		conv = fetched
		if conv != nil {
			c.convs.put(convID, conv)
		}
	}
	if !sendable(conv) {
		return engine.Sent{}, engine.ErrRecipientUnavailable
	}
	resp, err := cli.SendMessage(ctx, buildSendRequest(conv, req))
	if err := sendOutcome(resp, err); err != nil {
		return engine.Sent{}, err
	}
	return engine.Sent{ID: req.ID, Chat: req.Chat, Timestamp: time.Now().UTC()}, nil
}

func (c *Client) FetchMedia(ctx context.Context, m engine.Media) (io.ReadCloser, error) {
	cli, ok := c.liveClient()
	if !ok {
		c.mu.Lock()
		auth := c.auth
		c.mu.Unlock()
		if auth == nil {
			return nil, ErrNotPaired
		}
		cli, _ = c.newLibgm(auth)
	}
	return classifyMedia(cli.DownloadMedia(ctx, m.ID(), m.Key()))
}
