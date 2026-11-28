package engine

import "errors"

var (
	ErrNotStarted           = errors.New("engine: not started")
	ErrAlreadyStarted       = errors.New("engine: already started")
	ErrStopped              = errors.New("engine: stopped")
	ErrNotPaired            = errors.New("engine: no session is paired")
	ErrAlreadyPaired        = errors.New("engine: a session is already paired")
	ErrPairingNotAllowed    = errors.New("engine: pairing is allowed only while unpaired")
	ErrPairingInProgress    = errors.New("engine: a pairing attempt is already in progress")
	ErrPairRateLimited      = errors.New("engine: three pairing attempts were made in the last hour")
	ErrPairFailed           = errors.New("engine: pairing failed")
	ErrInvalidCookies       = errors.New("engine: invalid Google account cookies")
	ErrOwnerMismatch        = errors.New("engine: the session does not belong to the expected number")
	ErrAlreadyConnected     = errors.New("engine: already connected")
	ErrLoggedOut            = errors.New("engine: the session was logged out")
	ErrConnectRejected      = errors.New("engine: the connection was refused permanently")
	ErrClientOutdated       = errors.New("engine: the protocol client is outdated")
	ErrNotConnected         = errors.New("engine: not connected, nothing was sent")
	ErrRecipientUnavailable = errors.New("engine: the recipient cannot be reached from this account")
	ErrRejected             = errors.New("engine: Google Messages rejected the message")
	ErrOutcomeUnknown       = errors.New("engine: whether the message was sent is unknown")
	ErrSendBusy             = errors.New("engine: another send is in progress")
	ErrInvalidSend          = errors.New("engine: invalid send request")
	ErrUnsupported          = errors.New("engine: not supported")
	ErrMediaTooLarge        = errors.New("engine: the attachment exceeds the size limit")
	ErrMediaDeadline        = errors.New("engine: the attachment download exceeded its deadline")
	ErrMediaStalled         = errors.New("engine: the attachment download stalled")
	ErrInvalidMedia         = errors.New("engine: invalid attachment descriptor")
	ErrInvalidOwner         = errors.New("engine: the expected owner number is not E.164")
)

type RejectedError struct{ Code string }

func (e *RejectedError) Error() string {
	if e.Code == "" {
		return ErrRejected.Error()
	}
	return ErrRejected.Error() + " with code " + e.Code
}

func (e *RejectedError) Unwrap() error { return ErrRejected }

func RejectionCode(err error) string {
	if r, ok := errors.AsType[*RejectedError](err); ok {
		return r.Code
	}
	return ""
}

func SendOutcome(err error) string {
	switch {
	case err == nil:
		return "sent"
	case errors.Is(err, ErrNotConnected):
		return "not_connected"
	case errors.Is(err, ErrRecipientUnavailable):
		return "recipient_unavailable"
	case errors.Is(err, ErrRejected):
		return "rejected"
	case errors.Is(err, ErrSendBusy):
		return "busy"
	case errors.Is(err, ErrInvalidSend):
		return "invalid"
	}
	return "unknown"
}
