package bus_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"

	"github.com/comms-broker/gm-runner/internal/transport"
	"github.com/comms-broker/gm-runner/internal/transport/awsconf"
	"github.com/comms-broker/gm-runner/internal/transport/bus"
	"github.com/comms-broker/gm-runner/internal/transport/publisher"
	"github.com/comms-broker/gm-runner/pkg/awstest"
)

func newBus(t *testing.T) (*bus.Bus, *awstest.Server) {
	t.Helper()
	srv := awstest.New()
	t.Cleanup(srv.Close)
	clients := awsconf.New(awsconf.Config{
		Region:      "eu-west-1",
		BusName:     "gm-bus",
		Endpoints:   awsconf.Endpoints{EventBridge: srv.URL()},
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		MaxAttempts: 1,
	})
	return bus.New(clients), srv
}

func event(n int) transport.Event {
	return transport.Event{
		Source:     "gm.runner",
		DetailType: "session.state",
		Detail:     []byte(fmt.Sprintf(`{"n":%d}`, n)),
		Resources:  []string{"arn:aws:gm:::account/a1"},
	}
}

func TestPutRecordsEntry(t *testing.T) {
	b, srv := newBus(t)
	if err := b.Put(context.Background(), event(1)); err != nil {
		t.Fatal(err)
	}
	got := srv.Entries()
	if len(got) != 1 {
		t.Fatalf("entries = %d", len(got))
	}
	e := got[0]
	if e.EventBusName != "gm-bus" || e.Source != "gm.runner" || e.DetailType != "session.state" || e.Detail != `{"n":1}` || len(e.Resources) != 1 {
		t.Fatalf("entry = %+v", e)
	}
}

func TestPutClassifiesFailures(t *testing.T) {
	cases := []struct {
		name      string
		script    func(*awstest.Server)
		retryable bool
		entryCode string
	}{
		{"entry throttled", func(s *awstest.Server) { s.FailNextEntries(1, "ThrottlingException", "slow") }, true, "ThrottlingException"},
		{"entry internal", func(s *awstest.Server) { s.FailNextEntries(1, "InternalFailure", "oops") }, true, "InternalFailure"},
		{"entry denied", func(s *awstest.Server) { s.FailNextEntries(1, "NotAuthorizedForSourceException", "no") }, false, "NotAuthorizedForSourceException"},
		{"http 500", func(s *awstest.Server) { s.FailNextRequests(1, http.StatusInternalServerError, "InternalException") }, true, ""},
		{"http 503", func(s *awstest.Server) { s.FailNextRequests(1, http.StatusServiceUnavailable, "ServiceUnavailable") }, true, ""},
		{"http 400 throttling", func(s *awstest.Server) { s.FailNextRequests(1, http.StatusBadRequest, "ThrottlingException") }, true, ""},
		{"http 400 not found", func(s *awstest.Server) { s.FailNextRequests(1, http.StatusBadRequest, "ResourceNotFoundException") }, false, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, srv := newBus(t)
			tc.script(srv)
			err := b.Put(context.Background(), event(1))
			if err == nil || transport.IsRetryable(err) != tc.retryable {
				t.Fatalf("error = %v, want retryable=%v", err, tc.retryable)
			}
			var entryErr *bus.EntryError
			if tc.entryCode != "" && (!errors.As(err, &entryErr) || entryErr.Code != tc.entryCode) {
				t.Fatalf("error %v does not carry entry code %s", err, tc.entryCode)
			}
			if len(srv.Entries()) != 0 {
				t.Fatal("failed entry was recorded")
			}
			if err := b.Put(context.Background(), event(2)); err != nil {
				t.Fatalf("put after scripted failure: %v", err)
			}
		})
	}
}

func TestPutValidatesBeforeCalling(t *testing.T) {
	b, srv := newBus(t)
	bad := event(1)
	bad.Detail = []byte(`"text"`)
	if err := b.Put(context.Background(), bad); !errors.Is(err, transport.ErrInvalid) {
		t.Fatalf("error = %v", err)
	}
	if srv.Requests() != 0 {
		t.Fatal("invalid event reached the endpoint")
	}
}

func TestPutWithoutBusName(t *testing.T) {
	b := bus.New(awsconf.New(awsconf.Config{Region: "eu-west-1"}))
	if err := b.Put(context.Background(), event(1)); !transport.IsPermanent(err) {
		t.Fatalf("error = %v", err)
	}
}

func TestConcurrentPuts(t *testing.T) {
	b, srv := newBus(t)
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			if err := b.Put(context.Background(), event(i)); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if n := len(srv.Entries()); n != 32 {
		t.Fatalf("entries = %d", n)
	}
}

func TestPublisherRetriesThroughServerFailures(t *testing.T) {
	b, srv := newBus(t)
	srv.FailNextRequests(2, http.StatusServiceUnavailable, "ServiceUnavailable")
	srv.FailNextEntries(1, "ThrottlingException", "slow down")
	p := publisher.New(b, publisher.Options{MinBackoff: time.Millisecond, MaxBackoff: 4 * time.Millisecond})
	t.Cleanup(func() { _ = p.Close() })
	for i := range 5 {
		if err := p.Enqueue("account-1", event(i)); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := p.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	got := srv.Entries()
	if len(got) != 5 {
		t.Fatalf("entries = %d", len(got))
	}
	for i, e := range got {
		if e.Detail != fmt.Sprintf(`{"n":%d}`, i) {
			t.Fatalf("entry %d = %s", i, e.Detail)
		}
	}
	if srv.Requests() != 8 {
		t.Fatalf("requests = %d, want 5 successes and 3 scripted failures", srv.Requests())
	}
}
