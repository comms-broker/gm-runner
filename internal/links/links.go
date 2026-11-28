// Package links detects that a contact appears under a new conversation id and yields the identity link for it.
package links

import (
	"context"
	"fmt"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/envelope"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const Source = "rcs_fallback"

type Store interface {
	Last(ctx context.Context, participantID string) (conversationID string, err error)
	Swap(ctx context.Context, participantID, conversationID string) (previous string, changed bool, err error)
}

type Change struct {
	Identity     *runnerv1.IdentityLink
	participant  string
	conversation string
}

type Detector struct {
	store Store
}

func New(store Store) *Detector {
	return &Detector{store: store}
}

func (d *Detector) Observe(ctx context.Context, c engine.Conversation) (*Change, error) {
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
	previous, err := d.store.Last(ctx, participant)
	if err != nil {
		return nil, fmt.Errorf("links: last: %w", err)
	}
	conversation := c.Chat.ConversationID()
	if previous == conversation {
		return nil, nil
	}
	ch := &Change{participant: participant, conversation: conversation}
	if from, err := engine.NewChatID(previous); err == nil {
		ch.Identity = &runnerv1.IdentityLink{FromId: from.String(), ToId: c.Chat.String(), Source: Source}
	}
	return ch, nil
}

func (d *Detector) Commit(ctx context.Context, ch *Change) error {
	if ch == nil {
		return nil
	}
	if _, _, err := d.store.Swap(ctx, ch.participant, ch.conversation); err != nil {
		return fmt.Errorf("links: swap: %w", err)
	}
	return nil
}
