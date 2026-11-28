// Package inbox seals the engine's data events and appends them to the inbox, in order, before they are acknowledged.
package inbox

import (
	"container/list"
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

	ReasonBacklogFull = "backlog_full"
	ReasonStoreError  = "store_error"
	ReasonInvalid     = "invalid"
)

var (
	ErrBacklogFull = errors.New("inbox: backlog full")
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
	Timeout  time.Duration
}

type Writer struct {
	sealer   Sealer
	appender Appender
	links    *links.Detector
	metrics  Metrics
	timeout  time.Duration
	turn     chan struct{}
	partial  map[digest]*list.Element
	order    *list.List
}

type digest [sha256.Size]byte

type payload struct {
	sum    digest
	sealed []byte
}

func New(o Options) (*Writer, error) {
	if o.Sealer == nil || o.Appender == nil || o.Links == nil || o.Timeout <= 0 {
		return nil, errOptions
	}
	if o.Metrics == nil {
		o.Metrics = nopMetrics{}
	}
	return &Writer{
		sealer:   o.Sealer,
		appender: o.Appender,
		links:    o.Links,
		metrics:  o.Metrics,
		timeout:  o.Timeout,
		turn:     make(chan struct{}, 1),
		partial:  make(map[digest]*list.Element),
		order:    list.New(),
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
	sums := make([]digest, 0, len(envs))
	pending := make([]payload, 0, len(envs))
	for _, env := range envs {
		plain, err := envelope.Marshal(env)
		if err != nil || len(plain) > MaxPayload {
			w.metrics.Dropped(ReasonInvalid)
			continue
		}
		sum := sha256.Sum256(plain)
		sums = append(sums, sum)
		if _, written := w.partial[sum]; written {
			continue
		}
		sealed, err := w.sealer.Seal(plain)
		if err != nil {
			w.metrics.Refused(ReasonStoreError)
			return false
		}
		if len(sealed) > MaxPayload {
			w.metrics.Dropped(ReasonInvalid)
			continue
		}
		pending = append(pending, payload{sum: sum, sealed: sealed})
	}
	for _, p := range pending {
		if err := w.appender.AppendInbox(ctx, p.sealed); err != nil {
			if errors.Is(err, ErrBacklogFull) {
				w.metrics.Refused(ReasonBacklogFull)
			} else {
				w.metrics.Refused(ReasonStoreError)
			}
			return false
		}
		w.remember(p.sum)
	}
	if err := w.links.Commit(ctx, change); err != nil {
		w.metrics.Refused(ReasonStoreError)
		return false
	}
	for _, sum := range sums {
		w.forget(sum)
	}
	return true
}

func (w *Writer) remember(sum digest) {
	if _, ok := w.partial[sum]; ok {
		return
	}
	for w.order.Len() >= MaxPartial {
		oldest := w.order.Front()
		delete(w.partial, oldest.Value.(digest))
		w.order.Remove(oldest)
	}
	w.partial[sum] = w.order.PushBack(sum)
}

func (w *Writer) forget(sum digest) {
	if el, ok := w.partial[sum]; ok {
		w.order.Remove(el)
		delete(w.partial, sum)
	}
}

type nopMetrics struct{}

func (nopMetrics) Refused(string) {}
func (nopMetrics) Dropped(string) {}
