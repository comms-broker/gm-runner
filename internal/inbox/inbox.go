// Package inbox seals the engine's data events and appends them to the inbox, in order, before they are acknowledged.
package inbox

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/envelope"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/links"
)

const (
	MaxPayload = 1 << 20
	MaxPartial = 256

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
}

type Writer struct {
	sealer   Sealer
	appender Appender
	links    *links.Detector
	metrics  Metrics
	clock    engine.Clock
	timeout  time.Duration
	turn     chan struct{}
	partial  *lru[digest, int]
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
	return &Writer{
		sealer:   o.Sealer,
		appender: o.Appender,
		links:    o.Links,
		metrics:  o.Metrics,
		clock:    o.Clock,
		timeout:  o.Timeout,
		turn:     make(chan struct{}, 1),
		partial:  newLRU[digest, int](MaxPartial),
	}, nil
}

func (w *Writer) Handle(ev engine.Event) bool {
	if !engine.IsData(ev) {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), w.timeout)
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
	envs, err := envelope.Translate(ev)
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
	return true
}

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
		if w.clock.Now().Sub(start)+backoff > RetryFor {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-w.clock.After(backoff):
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
