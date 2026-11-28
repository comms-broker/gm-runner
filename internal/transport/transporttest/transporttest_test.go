package transporttest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/transport"
)

func TestBusRecordsAndFails(t *testing.T) {
	b := NewBus()
	ctx := context.Background()
	ev := transport.Event{Source: "gm.runner", DetailType: "t", Detail: []byte(`{}`)}
	b.FailNext(1, FailPermanent)
	if err := b.Put(ctx, ev); !transport.IsPermanent(err) {
		t.Fatalf("scripted failure = %v", err)
	}
	b.FailNext(1, FailRetryable)
	if err := b.Put(ctx, ev); !transport.IsRetryable(err) || !errors.Is(err, ErrInjected) {
		t.Fatalf("scripted retryable failure = %v", err)
	}
	if err := b.Put(ctx, ev); err != nil {
		t.Fatal(err)
	}
	ev.Detail = []byte(`[]`)
	if err := b.Put(ctx, ev); !errors.Is(err, transport.ErrInvalid) {
		t.Fatalf("invalid event accepted: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := b.Put(cancelled, ev); !transport.IsRetryable(err) {
		t.Fatalf("cancelled put = %v", err)
	}
	if len(b.Events()) != 1 || b.Calls() != 4 {
		t.Fatalf("events=%d calls=%d", len(b.Events()), b.Calls())
	}
}

func TestBusCopiesInput(t *testing.T) {
	b := NewBus()
	detail := []byte(`{"a":1}`)
	if err := b.Put(context.Background(), transport.Event{Source: "s", DetailType: "d", Detail: detail}); err != nil {
		t.Fatal(err)
	}
	detail[2] = 'z'
	if string(b.Events()[0].Detail) != `{"a":1}` {
		t.Fatal("fake kept a reference to the caller's detail")
	}
}

func TestKMSRefusesWrongKeyAndContext(t *testing.T) {
	k := NewKMS()
	ctx := context.Background()
	ec := map[string]string{"cb:tenant": "ten_0123456789abcdef", "cb:account": "acc_0123456789abcdef"}
	blob, err := k.Encrypt("key-a", []byte("account key"), ec)
	if err != nil {
		t.Fatal(err)
	}
	got, err := k.Decrypt(ctx, "key-a", blob, map[string]string{"cb:account": "acc_0123456789abcdef", "cb:tenant": "ten_0123456789abcdef"})
	if err != nil || string(got) != "account key" {
		t.Fatalf("Decrypt = %q, %v", got, err)
	}
	got[0] = 'X'
	if again, _ := k.Decrypt(ctx, "key-a", blob, ec); string(again) != "account key" {
		t.Fatal("Decrypt returned the stored plaintext")
	}

	cases := []struct {
		name string
		key  string
		blob []byte
		ec   map[string]string
		want error
	}{
		{"wrong key", "key-b", blob, ec, ErrWrongKey},
		{"missing context", "key-a", blob, nil, ErrWrongContext},
		{"other tenant", "key-a", blob, map[string]string{"cb:tenant": "ten_ffffffffffffffff", "cb:account": "acc_0123456789abcdef"}, ErrWrongContext},
		{"extra context", "key-a", blob, map[string]string{"cb:tenant": "ten_0123456789abcdef", "cb:account": "acc_0123456789abcdef", "x": "y"}, ErrWrongContext},
		{"unknown blob", "key-a", []byte("nope"), ec, ErrInvalidCiphertext},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, err := k.Decrypt(ctx, tc.key, tc.blob, tc.ec)
			if !errors.Is(err, tc.want) || !transport.IsPermanent(err) || out != nil {
				t.Fatalf("Decrypt = %q, %v; want permanent %v", out, err, tc.want)
			}
		})
	}
	if _, err := k.Decrypt(ctx, "", blob, ec); !errors.Is(err, transport.ErrInvalid) {
		t.Fatalf("empty key = %v", err)
	}
	if _, err := k.Encrypt("", []byte("x"), nil); !errors.Is(err, transport.ErrInvalid) {
		t.Fatalf("encrypt with empty key = %v", err)
	}
}

func TestKMSScriptedFailuresAndContext(t *testing.T) {
	k := NewKMS()
	blob, _ := k.Encrypt("k", []byte("p"), nil)
	k.FailNext(1, FailRetryable)
	k.FailNext(1, FailPermanent)
	ctx := context.Background()
	if _, err := k.Decrypt(ctx, "k", blob, nil); !transport.IsRetryable(err) {
		t.Fatalf("first = %v", err)
	}
	if _, err := k.Decrypt(ctx, "k", blob, nil); !transport.IsPermanent(err) || !errors.Is(err, ErrInjected) {
		t.Fatalf("second = %v", err)
	}
	if out, err := k.Decrypt(ctx, "k", blob, map[string]string{}); err != nil || string(out) != "p" {
		t.Fatalf("empty and nil contexts must match: %q %v", out, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := k.Decrypt(cancelled, "k", blob, nil); !transport.IsRetryable(err) {
		t.Fatalf("cancelled = %v", err)
	}
	if k.Calls() != 3 {
		t.Fatalf("calls = %d", k.Calls())
	}
}

func TestClockTimers(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	c := NewClock(start)
	if !c.Now().Equal(start) {
		t.Fatal("Now != start")
	}
	if _, ok := c.NextDeadline(); ok {
		t.Fatal("deadline without timers")
	}
	short, long, stopped := c.NewTimer(time.Second), c.NewTimer(time.Minute), c.NewTimer(time.Hour)
	if c.Pending() != 3 {
		t.Fatalf("pending = %d", c.Pending())
	}
	if d, _ := c.NextDeadline(); !d.Equal(start.Add(time.Second)) {
		t.Fatalf("next deadline = %v", d)
	}
	if !stopped.Stop() || stopped.Stop() {
		t.Fatal("Stop result wrong")
	}
	c.Advance(time.Second - time.Nanosecond)
	select {
	case <-short.C():
		t.Fatal("timer fired early")
	default:
	}
	c.Advance(time.Nanosecond)
	select {
	case at := <-short.C():
		if !at.Equal(start.Add(time.Second)) {
			t.Fatalf("fired at %v", at)
		}
	default:
		t.Fatal("timer did not fire")
	}
	if short.Stop() {
		t.Fatal("Stop reported a fired timer as stopped")
	}
	c.Advance(time.Hour)
	select {
	case <-long.C():
	default:
		t.Fatal("long timer did not fire")
	}
	select {
	case <-stopped.C():
		t.Fatal("stopped timer fired")
	default:
	}
	immediate := c.NewTimer(0)
	select {
	case <-immediate.C():
	default:
		t.Fatal("zero-duration timer did not fire at once")
	}
	if c.Pending() != 0 {
		t.Fatalf("pending = %d", c.Pending())
	}
}

func TestClockWaitPending(t *testing.T) {
	c := NewClock(time.Unix(0, 0))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go c.NewTimer(time.Second)
	if err := c.WaitPending(ctx, 1); err != nil {
		t.Fatal(err)
	}
	short, cancelShort := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancelShort()
	if err := c.WaitPending(short, 2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitPending ignored ctx: %v", err)
	}
}
