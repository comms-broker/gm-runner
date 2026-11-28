package gm

import (
	"errors"
	"net/http"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"

	"github.com/comms-broker/gm-runner/internal/engine"
)

func credentialError(err error) bool {
	if errors.Is(err, events.ErrRequestedEntityNotFound) || errors.Is(err, events.ErrInvalidCredentials) {
		return true
	}
	var httpErr events.HTTPError
	if errors.As(err, &httpErr) && httpErr.Resp != nil {
		switch httpErr.Resp.StatusCode {
		case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
			return true
		}
	}
	return false
}

func connectError(err error) error {
	if credentialError(err) {
		return errors.Join(engine.ErrLoggedOut, err)
	}
	return err
}

type statusEffect uint8

const (
	effectNone statusEffect = iota
	effectOpened
	effectEmit
	effectFail
)

func translateStatus(evt any, epoch uint64, google bool) (statusEffect, engine.Event) {
	switch e := evt.(type) {
	case *events.ListenRecovered:
		return effectOpened, engine.Connected{Epoch: epoch}
	case *events.ListenTemporaryError:
		return effectFail, engine.Disconnected{Epoch: epoch}
	case *events.ListenFatalError:
		if credentialError(e.Error) {
			return effectFail, engine.LoggedOut{Epoch: epoch}
		}
		return effectFail, engine.ConnectFailure{Epoch: epoch}
	case *events.PhoneNotResponding:
		return effectEmit, engine.PhoneUnreachable{Epoch: epoch}
	case *events.PhoneRespondingAgain:
		return effectEmit, engine.PhoneReachable{Epoch: epoch}
	case *events.PingFailed:
		if errors.Is(e.Error, events.ErrRequestedEntityNotFound) {
			return effectFail, engine.LoggedOut{Epoch: epoch}
		}
	case *gmproto.RevokePairData, *events.GaiaLoggedOut:
		return effectFail, engine.LoggedOut{Epoch: epoch}
	case *events.AuthTokenRefreshed:
		return effectEmit, engine.SessionChanged{}
	case *events.AccountChange:
		if !e.IsFake && e.GetEnabled() && !google {
			return effectFail, engine.ConnectFailure{Epoch: epoch}
		}
	case *gmproto.UserAlertEvent:
		switch e.GetAlertType() {
		case gmproto.AlertType_BROWSER_INACTIVE:
			return effectFail, engine.Replaced{Epoch: epoch}
		case gmproto.AlertType_BROWSER_INACTIVE_FROM_TIMEOUT, gmproto.AlertType_BROWSER_INACTIVE_FROM_INACTIVITY:
			return effectFail, engine.Disconnected{Epoch: epoch}
		}
	}
	return effectNone, nil
}

func openError(ev engine.Event, cause error) error {
	switch ev.(type) {
	case engine.LoggedOut:
		return errors.Join(engine.ErrLoggedOut, cause)
	case engine.ConnectFailure:
		return errors.Join(engine.ErrConnectRejected, cause)
	case engine.Replaced:
		return errors.Join(engine.ErrConnectRejected, errReplaced)
	}
	if cause == nil {
		return errListenFailed
	}
	return cause
}

var (
	errReplaced     = errors.New("gm: another browser session took over")
	errListenFailed = errors.New("gm: the long poll could not be opened")
)

func eventCause(evt any) error {
	switch e := evt.(type) {
	case *events.ListenTemporaryError:
		return e.Error
	case *events.ListenFatalError:
		return e.Error
	case *events.PingFailed:
		return e.Error
	}
	return nil
}

func pairingFailure(err error) engine.RejectReason {
	switch {
	case errors.Is(err, libgm.ErrIncorrectEmoji), errors.Is(err, libgm.ErrPairingCancelled):
		return engine.RejectCancelled
	case errors.Is(err, libgm.ErrPairingTimeout):
		return engine.RejectTimeout
	}
	return engine.RejectEngineError
}
