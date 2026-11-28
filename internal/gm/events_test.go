package gm

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"

	"github.com/comms-broker/gm-runner/internal/engine"
)

func httpErr(code int) error {
	return events.HTTPError{Action: "polling", Resp: &http.Response{StatusCode: code}}
}

func TestCredentialError(t *testing.T) {
	for _, tt := range []struct {
		err  error
		want bool
	}{
		{events.ErrRequestedEntityNotFound, true},
		{fmt.Errorf("refresh: %w", events.ErrInvalidCredentials), true},
		{httpErr(http.StatusUnauthorized), true},
		{httpErr(http.StatusForbidden), true},
		{httpErr(http.StatusNotFound), true},
		{httpErr(http.StatusServiceUnavailable), false},
		{events.HTTPError{}, false},
		{errors.New("dial tcp: timeout"), false},
		{nil, false},
	} {
		if got := credentialError(tt.err); got != tt.want {
			t.Fatalf("credentialError(%v) = %v", tt.err, got)
		}
	}
	if err := connectError(httpErr(401)); !errors.Is(err, engine.ErrLoggedOut) {
		t.Fatalf("connectError(401) = %v", err)
	}
	transient := errors.New("eof")
	if err := connectError(transient); !errors.Is(err, transient) || errors.Is(err, engine.ErrLoggedOut) {
		t.Fatalf("connectError(transient) = %v", err)
	}
}

func TestTranslateStatus(t *testing.T) {
	const epoch = 7
	alert := func(a gmproto.AlertType) *gmproto.UserAlertEvent { return &gmproto.UserAlertEvent{AlertType: a} }
	tests := []struct {
		name   string
		evt    any
		google bool
		effect statusEffect
		want   engine.Event
	}{
		{"long poll opened", &events.ListenRecovered{}, false, effectOpened, engine.Connected{Epoch: epoch}},
		{"temporary listen error", &events.ListenTemporaryError{Error: errors.New("eof")}, false, effectFail, engine.Disconnected{Epoch: epoch}},
		{"fatal listen error with credentials", &events.ListenFatalError{Error: httpErr(401)}, false, effectFail, engine.LoggedOut{Epoch: epoch}},
		{"fatal listen error otherwise", &events.ListenFatalError{Error: errors.New("not logged in")}, false, effectFail, engine.ConnectFailure{Epoch: epoch}},
		{"phone not responding", &events.PhoneNotResponding{}, false, effectEmit, engine.PhoneUnreachable{Epoch: epoch}},
		{"phone responding again", &events.PhoneRespondingAgain{}, false, effectEmit, engine.PhoneReachable{Epoch: epoch}},
		{"ping failed with unpairing", &events.PingFailed{Error: fmt.Errorf("x: %w", events.ErrRequestedEntityNotFound)}, false, effectFail, engine.LoggedOut{Epoch: epoch}},
		{"ping failed otherwise", &events.PingFailed{Error: errors.New("x")}, false, effectNone, nil},
		{"pair revoked by the phone", &gmproto.RevokePairData{}, false, effectFail, engine.LoggedOut{Epoch: epoch}},
		{"google account logged out", &events.GaiaLoggedOut{}, true, effectFail, engine.LoggedOut{Epoch: epoch}},
		{"token refreshed", &events.AuthTokenRefreshed{}, false, effectEmit, engine.SessionChanged{}},
		{"switched to google pairing", &events.AccountChange{AccountChangeOrSomethingEvent: &gmproto.AccountChangeOrSomethingEvent{Enabled: true}}, false, effectFail, engine.ConnectFailure{Epoch: epoch}},
		{"account change on a google session", &events.AccountChange{AccountChangeOrSomethingEvent: &gmproto.AccountChangeOrSomethingEvent{Enabled: true}}, true, effectNone, nil},
		{"synthetic account change", &events.AccountChange{AccountChangeOrSomethingEvent: &gmproto.AccountChangeOrSomethingEvent{Enabled: true}, IsFake: true}, false, effectNone, nil},
		{"another browser took over", alert(gmproto.AlertType_BROWSER_INACTIVE), false, effectFail, engine.Replaced{Epoch: epoch}},
		{"inactive from timeout", alert(gmproto.AlertType_BROWSER_INACTIVE_FROM_TIMEOUT), false, effectFail, engine.Disconnected{Epoch: epoch}},
		{"inactive from inactivity", alert(gmproto.AlertType_BROWSER_INACTIVE_FROM_INACTIVITY), false, effectFail, engine.Disconnected{Epoch: epoch}},
		{"browser active", alert(gmproto.AlertType_BROWSER_ACTIVE), false, effectNone, nil},
		{"battery low", alert(gmproto.AlertType_MOBILE_BATTERY_LOW), false, effectNone, nil},
		{"typing", &gmproto.TypingData{}, false, effectNone, nil},
		{"no data received", &events.NoDataReceived{}, false, effectNone, nil},
		{"pair successful", &events.PairSuccessful{}, false, effectNone, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			effect, ev := translateStatus(tt.evt, epoch, tt.google)
			if effect != tt.effect || ev != tt.want {
				t.Fatalf("translateStatus = %v, %+v; want %v, %+v", effect, ev, tt.effect, tt.want)
			}
		})
	}
}

func TestOpenError(t *testing.T) {
	cause := errors.New("cause")
	for _, tt := range []struct {
		ev   engine.Event
		want error
	}{
		{engine.LoggedOut{}, engine.ErrLoggedOut},
		{engine.ConnectFailure{}, engine.ErrConnectRejected},
		{engine.Replaced{}, engine.ErrConnectRejected},
		{engine.Disconnected{}, cause},
	} {
		if err := openError(tt.ev, cause); !errors.Is(err, tt.want) {
			t.Fatalf("openError(%T) = %v", tt.ev, err)
		}
	}
	if err := openError(engine.Disconnected{}, nil); !errors.Is(err, errListenFailed) {
		t.Fatalf("openError without a cause = %v", err)
	}
	for _, evt := range []any{&events.ListenTemporaryError{Error: cause}, &events.ListenFatalError{Error: cause}, &events.PingFailed{Error: cause}} {
		if !errors.Is(eventCause(evt), cause) {
			t.Fatalf("eventCause(%T) lost the cause", evt)
		}
	}
	if eventCause(&events.PhoneNotResponding{}) != nil {
		t.Fatal("eventCause invented a cause")
	}
}

func TestPairingFailure(t *testing.T) {
	for err, want := range map[error]engine.RejectReason{
		libgm.ErrIncorrectEmoji:                                           engine.RejectCancelled,
		libgm.ErrPairingCancelled:                                         engine.RejectCancelled,
		fmt.Errorf("%w (code: 1/2)", libgm.ErrPairingTimeout):             engine.RejectTimeout,
		errors.New("unknown error pairing"):                               engine.RejectEngineError,
		fmt.Errorf("%w (user chose 'not me')", libgm.ErrPairingCancelled): engine.RejectCancelled,
	} {
		if got := pairingFailure(err); got != want {
			t.Fatalf("pairingFailure(%v) = %v, want %v", err, got, want)
		}
	}
}
