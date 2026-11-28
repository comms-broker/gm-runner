package engine

import "time"

type Event interface{ engineEvent() }

type Protocol string

const (
	ProtocolUnknown Protocol = ""
	ProtocolSMS     Protocol = "sms"
	ProtocolMMS     Protocol = "mms"
	ProtocolRCS     Protocol = "rcs"
)

type RejectReason string

const (
	RejectOwnerMismatch     RejectReason = "owner_mismatch"
	RejectTimeout           RejectReason = "timeout"
	RejectCancelled         RejectReason = "cancelled"
	RejectAlreadyPaired     RejectReason = "already_paired"
	RejectUnsupportedMethod RejectReason = "unsupported_method"
	RejectEngineError       RejectReason = "engine_error"
)

func (r RejectReason) valid() bool {
	switch r {
	case RejectOwnerMismatch, RejectTimeout, RejectCancelled, RejectAlreadyPaired, RejectUnsupportedMethod, RejectEngineError:
		return true
	}
	return false
}

type DropReason string

const (
	DropResync  DropReason = "resync"
	DropStatus  DropReason = "status"
	DropInvalid DropReason = "invalid"
)

func (r DropReason) label() string {
	switch r {
	case DropResync, DropStatus, DropInvalid:
		return string(r)
	}
	return "other"
}

type Attachment struct {
	Kind     MediaKind
	MimeType string
	Size     int64
	Name     string
	Media    Media
}

func (a Attachment) Pending() bool { return a.Media.IsZero() }

type Message struct {
	Chat        ChatID
	ID          string
	SendID      string
	Sender      ParticipantID
	SenderKey   string
	FromMe      bool
	Timestamp   time.Time
	Protocol    Protocol
	Text        string
	Subject     string
	ReplyTo     string
	Attachments []Attachment
	Fingerprint string
	Redelivered bool
	Unsupported bool
}

type Edit struct {
	Chat        ChatID
	ID          string
	Sender      ParticipantID
	SenderKey   string
	FromMe      bool
	Timestamp   time.Time
	Text        string
	Subject     string
	Attachments []Attachment
	Fingerprint string
}

type Revoke struct {
	Chat      ChatID
	ID        string
	Sender    ParticipantID
	SenderKey string
	FromMe    bool
	Timestamp time.Time
}

type Participant struct {
	ID   ParticipantID
	Key  string
	Name string
	Self bool
}

type Conversation struct {
	Chat         ChatID
	Name         string
	Group        bool
	Protocol     Protocol
	Participants []Participant
}

type (
	Connected        struct{ Epoch uint64 }
	Disconnected     struct{ Epoch uint64 }
	PhoneUnreachable struct{ Epoch uint64 }
	PhoneReachable   struct{ Epoch uint64 }
	LoggedOut        struct{ Epoch uint64 }
	Replaced         struct{ Epoch uint64 }
	Outdated         struct{ Epoch uint64 }
	ConnectFailure   struct{ Epoch uint64 }
	SelfNumbers      struct {
		Epoch    uint64
		Numbers  []string
		Complete bool
	}
	PairingQR struct {
		Epoch     uint64
		Payload   string
		ExpiresAt time.Time
	}
	PairingEmoji struct {
		Epoch uint64
		Emoji string
	}
	Paired struct {
		Epoch   uint64
		Numbers []string
	}
	PairingFailed struct {
		Epoch  uint64
		Reason RejectReason
	}
	SessionChanged struct{}
	Dropped        struct{ Reason DropReason }
)

func (Message) engineEvent()          {}
func (Edit) engineEvent()             {}
func (Revoke) engineEvent()           {}
func (Conversation) engineEvent()     {}
func (Connected) engineEvent()        {}
func (Disconnected) engineEvent()     {}
func (PhoneUnreachable) engineEvent() {}
func (PhoneReachable) engineEvent()   {}
func (LoggedOut) engineEvent()        {}
func (Replaced) engineEvent()         {}
func (Outdated) engineEvent()         {}
func (ConnectFailure) engineEvent()   {}
func (SelfNumbers) engineEvent()      {}
func (PairingQR) engineEvent()        {}
func (PairingEmoji) engineEvent()     {}
func (Paired) engineEvent()           {}
func (PairingFailed) engineEvent()    {}
func (SessionChanged) engineEvent()   {}
func (Dropped) engineEvent()          {}

func IsData(ev Event) bool {
	switch ev.(type) {
	case Message, Edit, Revoke, Conversation:
		return true
	}
	return false
}
