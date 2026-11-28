// Package inbox seals the engine's data events and appends them to the inbox, in order, before they are acknowledged.
package inbox

import (
	"context"
	"crypto/sha256"
	"errors"
	"strconv"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/envelope"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/links"
)

const (
	MaxPayload = 1 << 20
	MaxPartial = 256
	MaxEdits   = 256
	MaxAliases = 1024

	MinBackoff = 250 * time.Millisecond
	MaxBackoff = 5 * time.Second
	RetryFor   = 30 * time.Second

	ReasonBacklogFull = "backlog_full"
	ReasonStoreError  = "store_error"
	ReasonInvalid     = "invalid"
	ReasonTooLarge    = "too_large"
)

var (
	ErrBacklogFull = errors.New("inbox: backlog full")
	ErrTransient   = errors.New("inbox: transient append failure")
	errOptions     = errors.New("inbox: sealer, appender, links and a positive timeout are required")
)

type Sealer interface {
	Seal(plaintext []byte) ([]byte, error)
}

type Appender interface {
	AppendInbox(ctx context.Context, payload []byte) error
}

type Metrics interface {
	Refused(reason string)
	Dropped(reason string)
}

type Options struct {
	Sealer   Sealer
	Appender Appender
	Links    *links.Detector
	Metrics  Metrics
	Clock    engine.Clock
	Timeout  time.Duration
	Context  context.Context
}

type Writer struct {
	sealer   Sealer
	appender Appender
	links    *links.Detector
	metrics  Metrics
	clock    engine.Clock
	timeout  time.Duration
	base     context.Context
	turn     chan struct{}
	partial  *lru[digest, int]
	edits    *lru[string, revision]
	aliases  *lru[string, string]
	lastRev  int64
}

type revision struct {
	content string
	value   string
}

type digest [sha256.Size]byte

type row struct {
	sealed   []byte
	identity bool
}

func New(o Options) (*Writer, error) {
	if o.Sealer == nil || o.Appender == nil || o.Links == nil || o.Timeout <= 0 {
		return nil, errOptions
	}
	if o.Metrics == nil {
		o.Metrics = nopMetrics{}
	}
	if o.Clock == nil {
		o.Clock = engine.SystemClock()
	}
	if o.Context == nil {
		o.Context = context.Background()
	}
	return &Writer{
		sealer:   o.Sealer,
		appender: o.Appender,
		links:    o.Links,
		metrics:  o.Metrics,
		clock:    o.Clock,
		timeout:  o.Timeout,
		base:     o.Context,
		turn:     make(chan struct{}, 1),
		partial:  newLRU[digest, int](MaxPartial),
		edits:    newLRU[string, revision](MaxEdits),
		aliases:  newLRU[string, string](MaxAliases),
	}, nil
}

func (w *Writer) Handle(ev engine.Event) bool {
	if !engine.IsData(ev) {
		return true
	}
	ctx, cancel := context.WithTimeout(w.base, w.timeout)
	defer cancel()
	select {
	case w.turn <- struct{}{}:
	case <-ctx.Done():
		w.metrics.Refused(ReasonStoreError)
		return false
	}
	defer func() { <-w.turn }()
	return w.write(ctx, ev)
}

func (w *Writer) write(ctx context.Context, ev engine.Event) bool {
	envs, err := w.translate(ev)
	if err != nil {
		w.metrics.Dropped(ReasonInvalid)
		return true
	}
	var change *links.Change
	if conv, ok := ev.(engine.Conversation); ok {
		if change, err = w.links.Observe(ctx, conv); err != nil {
			w.metrics.Refused(ReasonStoreError)
			return false
		}
		if change != nil && change.Identity != nil {
			envs = append([]*runnerv1.InboxEnvelope{{V: envelope.Version, Event: &runnerv1.InboxEnvelope_Identity{Identity: change.Identity}}}, envs...)
		}
	}
	rows, sum, ok := w.seal(envs)
	if !ok {
		return false
	}
	written, _ := w.partial.get(sum)
	for i, r := range rows {
		if i < written && !r.identity {
			continue
		}
		if err := w.append(ctx, r.sealed); err != nil {
			if n := max(written, i); n > 0 {
				w.partial.put(sum, n)
			}
			w.refuse(err)
			return false
		}
	}
	w.partial.put(sum, len(rows))
	if err := w.links.Commit(ctx, change); err != nil {
		w.metrics.Refused(ReasonStoreError)
		return false
	}
	w.partial.remove(sum)
	w.settle(ev)
	return true
}

func (w *Writer) translate(ev engine.Event) ([]*runnerv1.InboxEnvelope, error) {
	switch e := ev.(type) {
	case engine.Message:
		e.ReplyTo = w.alias(e.Chat, e.ReplyTo)
		return envelope.FromMessage(e)
	case engine.Edit:
		rev := w.revision(e)
		e.ID = w.alias(e.Chat, e.ID)
		return envelope.FromEdit(e, rev)
	case engine.Revoke:
		e.ID = w.alias(e.Chat, e.ID)
		return envelope.Translate(e)
	}
	return envelope.Translate(ev)
}

func (w *Writer) settle(ev engine.Event) {
	switch e := ev.(type) {
	case engine.Message:
		if e.SendID != "" && e.ID != "" && e.SendID != e.ID {
			w.aliases.put(messageKey(e.Chat, e.ID), e.SendID)
		}
	case engine.Edit:
		w.edits.remove(messageKey(e.Chat, e.ID))
	}
}

func (w *Writer) alias(chat engine.ChatID, id string) string {
	if id == "" {
		return id
	}
	if sendID, ok := w.aliases.get(messageKey(chat, id)); ok {
		return sendID
	}
	return id
}

func (w *Writer) revision(e engine.Edit) string {
	key, content := messageKey(e.Chat, e.ID), envelope.EditID(e, "")
	if r, ok := w.edits.get(key); ok && r.content == content {
		return r.value
	}
	n := max(w.clock.Now().UnixNano(), w.lastRev+1)
	w.lastRev = n
	r := revision{content: content, value: strconv.FormatInt(n, 36)}
	w.edits.put(key, r)
	return r.value
}

func messageKey(chat engine.ChatID, id string) string { return chat.String() + "\x00" + id }

func (w *Writer) seal(envs []*runnerv1.InboxEnvelope) ([]row, digest, bool) {
	rows := make([]row, 0, len(envs))
	h := sha256.New()
	for _, env := range envs {
		plain, err := envelope.Marshal(env)
		if err != nil {
			w.metrics.Dropped(ReasonInvalid)
			continue
		}
		if len(plain) > MaxPayload {
			w.metrics.Dropped(ReasonTooLarge)
			continue
		}
		sealed, err := w.sealer.Seal(plain)
		if err != nil {
			w.metrics.Refused(ReasonStoreError)
			return nil, digest{}, false
		}
		if len(sealed) > MaxPayload {
			w.metrics.Dropped(ReasonTooLarge)
			continue
		}
		part := sha256.Sum256(plain)
		h.Write(part[:])
		rows = append(rows, row{sealed: sealed, identity: env.GetIdentity() != nil})
	}
	var sum digest
	h.Sum(sum[:0])
	return rows, sum, true
}

func (w *Writer) append(ctx context.Context, sealed []byte) error {
	start := w.clock.Now()
	backoff := MinBackoff
	for {
		err := w.appender.AppendInbox(ctx, sealed)
		if err == nil || !retryable(err) || ctx.Err() != nil {
			return err
		}
		left := RetryFor - w.clock.Now().Sub(start)
		if left <= 0 {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-w.clock.After(min(backoff, left)):
		}
		backoff = min(2*backoff, MaxBackoff)
	}
}

func retryable(err error) bool {
	return errors.Is(err, ErrTransient) || errors.Is(err, ErrBacklogFull)
}

func (w *Writer) refuse(err error) {
	if errors.Is(err, ErrBacklogFull) {
		w.metrics.Refused(ReasonBacklogFull)
		return
	}
	w.metrics.Refused(ReasonStoreError)
}

type nopMetrics struct{}

func (nopMetrics) Refused(string) {}
func (nopMetrics) Dropped(string) {}
