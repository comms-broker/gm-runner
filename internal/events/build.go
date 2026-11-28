// Package events builds the runner's EventBridge events and publishes them through a bounded, ordered, asynchronous queue.
package events

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/comms-broker/gm-runner/internal/engine"
	eventsv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/events/v1"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const (
	Source               = "commsbroker.runner"
	TypeEngineState      = "engine.state"
	TypePairingQR        = "pairing.qr"
	TypePairingSucceeded = "pairing.succeeded"
	TypePairingRejected  = "pairing.rejected"
	idPrefix             = "evt_"
)

var disconnectReasons = map[engine.Reason]bool{
	engine.ReasonLoggedOut:        true,
	engine.ReasonReplaced:         true,
	"temporary_ban":               true,
	"cat_refresh":                 true,
	engine.ReasonConnectFailure:   true,
	engine.ReasonOwnerMismatch:    true,
	engine.ReasonPhoneUnreachable: true,
	engine.ReasonOutdated:         true,
	engine.ReasonRestartBudget:    true,
}

func NewID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return idPrefix + hex.EncodeToString(b[:])
}

type Builder struct {
	TenantID      string
	AccountID     string
	RunnerVersion string
	Now           func() time.Time
	NewID         func() string
}

func (b Builder) envelope(eventType string) *eventsv1.Event {
	now, newID := b.Now, b.NewID
	if now == nil {
		now = time.Now
	}
	if newID == nil {
		newID = NewID
	}
	return &eventsv1.Event{Id: newID(), Type: eventType, Time: timestamppb.New(now()), TenantId: b.TenantID, AccountId: b.AccountID}
}

func (b Builder) EngineState(st engine.Status) *eventsv1.Event {
	ev := b.envelope(TypeEngineState)
	data := &eventsv1.EngineStateChanged{State: StateString(st.State), Paired: st.Paired, RunnerVersion: b.RunnerVersion}
	if st.State == engine.StateDisconnected {
		data.Reason = ReasonString(st.Reason)
	}
	ev.Data = &eventsv1.Event_EngineState{EngineState: data}
	return ev
}

func (b Builder) PairingQR(expiresAt time.Time) *eventsv1.Event {
	ev := b.envelope(TypePairingQR)
	data := &eventsv1.PairingQRIssued{}
	if !expiresAt.IsZero() {
		data.ExpiresAt = timestamppb.New(expiresAt)
	}
	ev.Data = &eventsv1.Event_PairingQr{PairingQr: data}
	return ev
}

func (b Builder) PairingSucceeded() *eventsv1.Event {
	ev := b.envelope(TypePairingSucceeded)
	ev.Data = &eventsv1.Event_PairingSucceeded{PairingSucceeded: &eventsv1.PairingSucceeded{}}
	return ev
}

func (b Builder) PairingRejected(reason runnerv1.PairRejection) *eventsv1.Event {
	ev := b.envelope(TypePairingRejected)
	ev.Data = &eventsv1.Event_PairingRejected{PairingRejected: &eventsv1.PairingRejected{Reason: RejectionString(reason)}}
	return ev
}

func StateString(s engine.State) string {
	switch s {
	case engine.StateUnpaired, engine.StateConnecting, engine.StateConnected, engine.StateDisconnected:
		return string(s)
	}
	return ""
}

func ReasonString(r engine.Reason) string {
	if disconnectReasons[r] {
		return string(r)
	}
	return ""
}

func RejectionString(r runnerv1.PairRejection) string {
	if r == runnerv1.PairRejection_PAIR_REJECTION_UNSPECIFIED {
		r = runnerv1.PairRejection_PAIR_REJECTION_ENGINE_ERROR
	}
	name, ok := runnerv1.PairRejection_name[int32(r)]
	if !ok {
		name = runnerv1.PairRejection_PAIR_REJECTION_ENGINE_ERROR.String()
	}
	return strings.ToLower(strings.TrimPrefix(name, "PAIR_REJECTION_"))
}

func Marshal(ev *eventsv1.Event) ([]byte, error) {
	raw, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(ev)
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	if err := json.Compact(&out, raw); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}
