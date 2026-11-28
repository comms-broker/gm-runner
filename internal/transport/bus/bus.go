// Package bus implements transport.Bus on EventBridge PutEvents.
package bus

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge/types"

	"github.com/comms-broker/gm-runner/internal/transport"
	"github.com/comms-broker/gm-runner/internal/transport/awsconf"
)

const op = "eventbridge put"

type EntryError struct {
	Code    string
	Message string
}

func (e *EntryError) Error() string { return fmt.Sprintf("entry failed: %s: %s", e.Code, e.Message) }

type Bus struct {
	clients *awsconf.Clients
	name    string
}

var _ transport.Bus = (*Bus)(nil)

func New(clients *awsconf.Clients) *Bus {
	return &Bus{clients: clients, name: clients.Config().BusName}
}

func (b *Bus) Put(ctx context.Context, e transport.Event) error {
	if b.name == "" {
		return transport.Permanent(op, errors.New("no event bus configured"))
	}
	if err := transport.ValidateEvent(e); err != nil {
		return err
	}
	client, err := b.clients.EventBridge(ctx)
	if err != nil {
		return err
	}
	out, err := client.PutEvents(ctx, &eventbridge.PutEventsInput{Entries: []types.PutEventsRequestEntry{{
		EventBusName: aws.String(b.name),
		Source:       aws.String(e.Source),
		DetailType:   aws.String(e.DetailType),
		Detail:       aws.String(string(e.Detail)),
		Resources:    e.Resources,
	}}})
	if err != nil {
		return awsconf.Classify(op, err)
	}
	return checkEntries(out)
}

func checkEntries(out *eventbridge.PutEventsOutput) error {
	if len(out.Entries) != 1 {
		return transport.Retryable(op, fmt.Errorf("response has %d entries, want 1", len(out.Entries)))
	}
	entry := out.Entries[0]
	code := aws.ToString(entry.ErrorCode)
	if out.FailedEntryCount == 0 && code == "" {
		return nil
	}
	if code == "" {
		code = "Unknown"
	}
	entryErr := &EntryError{Code: code, Message: aws.ToString(entry.ErrorMessage)}
	if awsconf.IsRetryableCode(code) {
		return transport.Retryable(op, entryErr)
	}
	return transport.Permanent(op, entryErr)
}
