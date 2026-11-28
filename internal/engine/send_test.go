package engine_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
)

func TestSendOutcomes(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	h.connected()
	c := chat(t, "42")
	tests := []struct {
		name    string
		fn      func(context.Context, engine.SendRequest) (engine.Sent, error)
		want    error
		outcome string
		code    string
	}{
		{name: "sent", fn: func(_ context.Context, r engine.SendRequest) (engine.Sent, error) { return engine.Sent{}, nil }, outcome: "sent"},
		{name: "not connected", fn: func(context.Context, engine.SendRequest) (engine.Sent, error) {
			return engine.Sent{}, engine.ErrNotConnected
		}, want: engine.ErrNotConnected, outcome: "not_connected"},
		{name: "recipient unavailable", fn: func(context.Context, engine.SendRequest) (engine.Sent, error) {
			return engine.Sent{}, engine.ErrRecipientUnavailable
		}, want: engine.ErrRecipientUnavailable, outcome: "recipient_unavailable"},
		{name: "rejected", fn: func(context.Context, engine.SendRequest) (engine.Sent, error) {
			return engine.Sent{}, &engine.RejectedError{Code: "failure_4"}
		}, want: engine.ErrRejected, outcome: "rejected", code: "failure_4"},
		{name: "unknown", fn: func(context.Context, engine.SendRequest) (engine.Sent, error) {
			return engine.Sent{}, engine.ErrOutcomeUnknown
		}, want: engine.ErrOutcomeUnknown, outcome: "unknown"},
		{name: "unclassified error", fn: func(context.Context, engine.SendRequest) (engine.Sent, error) {
			return engine.Sent{}, errors.New("eof")
		}, want: engine.ErrOutcomeUnknown, outcome: "unknown"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h.c.mu.Lock()
			h.c.sendFn = tt.fn
			h.c.mu.Unlock()
			sent, err := h.e.Send(context.Background(), engine.SendRequest{ID: "4a8c1d2e-0000-4000-8000-000000000001", Chat: c, Text: "hello"})
			if tt.want == nil {
				if err != nil || sent.ID != "4a8c1d2e-0000-4000-8000-000000000001" || sent.Chat != c || !sent.Timestamp.Equal(h.clock.Now()) {
					t.Fatalf("Send = %+v, %v", sent, err)
				}
			} else if !errors.Is(err, tt.want) {
				t.Fatalf("Send error = %v, want %v", err, tt.want)
			}
			if got := engine.SendOutcome(err); got != tt.outcome {
				t.Fatalf("SendOutcome = %q, want %q", got, tt.outcome)
			}
			if got := engine.RejectionCode(err); got != tt.code {
				t.Fatalf("RejectionCode = %q, want %q", got, tt.code)
			}
		})
	}
}

func TestSendValidation(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	h.connected()
	c := chat(t, "42")
	for _, req := range []engine.SendRequest{
		{Chat: c, Text: "x"},
		{ID: "id with space", Chat: c, Text: "x"},
		{ID: strings.Repeat("a", 200), Chat: c, Text: "x"},
		{ID: "a", Text: "x"},
		{ID: "a", Chat: c, Text: "   "},
		{ID: "a", Chat: c, Text: "bad \xff utf8"},
		{ID: "a", Chat: c, Text: strings.Repeat("x", engine.MaxSendText+1)},
		{ID: "a", Chat: c, Text: "x", ReplyTo: "reply id"},
	} {
		if _, err := h.e.Send(context.Background(), req); !errors.Is(err, engine.ErrInvalidSend) || engine.SendOutcome(err) != "invalid" {
			t.Fatalf("Send(%+v) = %v, want ErrInvalidSend", req, err)
		}
	}
}

func TestSendRefusedUnlessConnected(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	call := h.c.nextConnect(t)
	req := engine.SendRequest{ID: "a", Chat: chat(t, "1"), Text: "x"}
	if _, err := h.e.Send(context.Background(), req); !errors.Is(err, engine.ErrNotConnected) {
		t.Fatalf("Send while connecting = %v", err)
	}
	call.reply <- nil
	h.wait(engine.StateConnected, "", true)
	if _, err := h.e.Send(context.Background(), req); err != nil {
		t.Fatalf("Send while connected = %v", err)
	}
}

func TestSendIsOneAtATime(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	h.start(0)
	h.connected()
	entered := make(chan struct{})
	release := make(chan struct{})
	h.c.mu.Lock()
	h.c.sendFn = func(ctx context.Context, r engine.SendRequest) (engine.Sent, error) {
		close(entered)
		<-release
		return engine.Sent{ID: r.ID, Chat: r.Chat, Timestamp: time.Unix(1, 0)}, nil
	}
	h.c.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		_, err := h.e.Send(context.Background(), engine.SendRequest{ID: "a", Chat: chat(t, "1"), Text: "x"})
		done <- err
	}()
	<-entered
	if _, err := h.e.Send(context.Background(), engine.SendRequest{ID: "b", Chat: chat(t, "1"), Text: "y"}); !errors.Is(err, engine.ErrSendBusy) || engine.SendOutcome(err) != "busy" {
		t.Fatalf("concurrent Send = %v, want ErrSendBusy", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("first Send = %v", err)
	}
}

func TestNewSendID(t *testing.T) {
	seen := map[string]bool{}
	for range 100 {
		id := engine.NewSendID()
		if len(id) != 36 || id[14] != '4' || !strings.ContainsAny(id[19:20], "89ab") || strings.Count(id, "-") != 4 || seen[id] {
			t.Fatalf("NewSendID = %q", id)
		}
		seen[id] = true
	}
}

func TestRequestHistoryIsUnsupported(t *testing.T) {
	h := newHarness(t, newMock(true, owner))
	if err := h.e.RequestHistory(context.Background(), engine.HistoryRequest{Chat: chat(t, "1"), Count: 10}); !errors.Is(err, engine.ErrUnsupported) {
		t.Fatalf("RequestHistory = %v", err)
	}
}

func TestRejectedErrorText(t *testing.T) {
	if got := (&engine.RejectedError{}).Error(); got != engine.ErrRejected.Error() {
		t.Fatalf("Error() = %q", got)
	}
	if got := (&engine.RejectedError{Code: "x"}).Error(); !strings.HasSuffix(got, "with code x") {
		t.Fatalf("Error() = %q", got)
	}
}
