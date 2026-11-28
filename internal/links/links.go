// Package links detects that a contact appears under a new conversation id and yields the identity link for it.
package links

import (
	"container/list"
	"context"
	"fmt"
	"sync"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/envelope"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const (
	Source     = "rcs_fallback"
	MaxPending = 256
)

type Store interface {
	Swap(ctx context.Context, participantID, conversationID string) (previous string, changed bool, err error)
}

type Link struct {
	Identity    *runnerv1.IdentityLink
	participant string
}

type Detector struct {
	store   Store
	mu      sync.Mutex
	pending map[string]*list.Element
	order   *list.List
}

func New(store Store) *Detector {
	return &Detector{store: store, pending: make(map[string]*list.Element), order: list.New()}
}

func (d *Detector) Observe(ctx context.Context, c engine.Conversation) (*Link, error) {
	if c.Group || c.Chat.IsZero() {
		return nil, nil
	}
	other, ok := envelope.OtherParticipant(c)
	if !ok {
		return nil, nil
	}
	if _, ok := other.ID.Phone(); !ok {
		return nil, nil
	}
	participant := other.ID.String()
	previous, changed, err := d.store.Swap(ctx, participant, c.Chat.ConversationID())
	if err != nil {
		return nil, fmt.Errorf("links: swap: %w", err)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !changed {
		if el, ok := d.pending[participant]; ok {
			if l := el.Value.(*Link); l.Identity.GetToId() == c.Chat.String() {
				return l, nil
			}
		}
		return nil, nil
	}
	from, err := engine.NewChatID(previous)
	if err != nil || from == c.Chat {
		d.forget(participant)
		return nil, nil
	}
	l := &Link{
		Identity:    &runnerv1.IdentityLink{FromId: from.String(), ToId: c.Chat.String(), Source: Source},
		participant: participant,
	}
	d.remember(l)
	return l, nil
}

func (d *Detector) Commit(l *Link) {
	if l == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if el, ok := d.pending[l.participant]; ok && el.Value.(*Link) == l {
		d.forget(l.participant)
	}
}

func (d *Detector) Pending() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.pending)
}

func (d *Detector) remember(l *Link) {
	d.forget(l.participant)
	for d.order.Len() >= MaxPending {
		oldest := d.order.Front()
		delete(d.pending, oldest.Value.(*Link).participant)
		d.order.Remove(oldest)
	}
	d.pending[l.participant] = d.order.PushBack(l)
}

func (d *Detector) forget(participant string) {
	if el, ok := d.pending[participant]; ok {
		d.order.Remove(el)
		delete(d.pending, participant)
	}
}
