package app

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/engine/enginetest"
	"github.com/comms-broker/gm-runner/internal/inbox"
	"github.com/comms-broker/gm-runner/internal/keys"
	"github.com/comms-broker/gm-runner/internal/links"
	"github.com/comms-broker/gm-runner/internal/logx"
	"github.com/comms-broker/gm-runner/internal/store"
)

func TestFenceRefusesWritesOnceClosed(t *testing.T) {
	f := newFence(time.Now, time.Minute)
	if err := f.do(func() error { return nil }); err != nil {
		t.Fatalf("open fence refused a write: %v", err)
	}
	got := f.close(context.Background())
	if !got.Held || got.Writes != 1 || f.ctx.Err() == nil {
		t.Fatalf("closure %+v, context %v", got, f.ctx.Err())
	}
	ran := false
	if err := f.do(func() error { ran = true; return nil }); !errors.Is(err, errFenced) || ran {
		t.Fatalf("write after close = %v, ran %v", err, ran)
	}
	if again := f.close(context.Background()); again != got {
		t.Fatalf("second close %+v, first %+v", again, got)
	}
}

func TestFenceCloseWaitsForTheWriteInFlightAndAdmitsNoNewOne(t *testing.T) {
	var ended atomic.Bool
	early := false
	f := newFence(func() time.Time {
		early = !ended.Load()
		return time.Now()
	}, time.Minute)
	entered, release := make(chan struct{}), make(chan struct{})
	writing := runAsync(func() error {
		return f.do(func() error {
			close(entered)
			<-release
			ended.Store(true)
			return nil
		})
	})
	<-entered
	closed := make(chan closure, 1)
	go func() { closed <- f.close(context.Background()) }()
	admitted := int64(0)
	enginetest.Eventually(t, func() bool {
		err := f.do(func() error { admitted++; return nil })
		return errors.Is(err, errFenced)
	}, "writes to be refused while the fence closes")
	select {
	case c := <-closed:
		t.Fatalf("close returned %+v with a write in flight", c)
	default:
	}
	close(release)
	if err := wait(t, writing); err != nil {
		t.Fatal(err)
	}
	var c closure
	select {
	case c = <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("close did not return after the write ended")
	}
	if !c.Held || c.Writes != 1+admitted || early {
		t.Fatalf("closure %+v, %d probes admitted, instant taken before the write ended %v", c, admitted, early)
	}
}

func TestFenceCloseCancelsTheWriteInFlight(t *testing.T) {
	f := newFence(time.Now, time.Minute)
	entered := make(chan struct{})
	writing := runAsync(func() error {
		return f.do(func() error {
			close(entered)
			<-f.ctx.Done()
			return f.ctx.Err()
		})
	})
	<-entered
	if c := f.close(context.Background()); !c.Held || c.Writes != 1 {
		t.Fatalf("closure %+v", c)
	}
	if err := wait(t, writing); !errors.Is(err, context.Canceled) {
		t.Fatalf("write = %v", err)
	}
}

func TestFenceCloseWaitsNoLongerThanTheWriteDeadline(t *testing.T) {
	const deadline = 50 * time.Millisecond
	f := newFence(time.Now, deadline)
	entered, release := make(chan struct{}), make(chan struct{})
	writing := runAsync(func() error {
		return f.do(func() error {
			close(entered)
			<-release
			return nil
		})
	})
	t.Cleanup(func() {
		close(release)
		_ = wait(t, writing)
	})
	<-entered
	began := time.Now()
	c := f.close(context.Background())
	if took := time.Since(began); c.Held || took < deadline || took > deadline+5*time.Second {
		t.Fatalf("closure %+v after %v", c, took)
	}
	if err := f.do(func() error { return nil }); !errors.Is(err, errFenced) {
		t.Fatalf("write after a timed-out close = %v", err)
	}
}

func TestFenceSinkAcknowledgesNothingOnceClosed(t *testing.T) {
	f := newFence(time.Now, time.Minute)
	calls, fenced := 0, 0
	sink := f.sink(func(engine.Event) bool { calls++; return true }, func() { fenced++ })
	if !sink(engine.Message{}) || fenced != 0 {
		t.Fatalf("open fence refused an event, %d counted as fenced", fenced)
	}
	f.close(context.Background())
	if sink(engine.Message{}) || calls != 1 || fenced != 1 {
		t.Fatalf("closed fence took an event, %d handler calls, %d counted as fenced", calls, fenced)
	}
}

func TestNoInsertBeginsAfterTheFenceClosesOnAStolenLease(t *testing.T) {
	t.Parallel()
	const accounts, iterations = 4, 200
	for a := range accounts {
		t.Run(fmt.Sprintf("account-%d", a), func(t *testing.T) {
			t.Parallel()
			hammerAStolenLease(t, iterations/accounts)
		})
	}
}

func hammerAStolenLease(t *testing.T, iterations int) {
	const writers = 4
	e := newEnv(t)
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{DSN: e.acct.DSN, TenantID: e.acct.TenantID, AccountID: e.acct.AccountID})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	kv, err := st.DeviceStore(e.sealer(keys.LabelDeviceStore))
	if err != nil {
		t.Fatal(err)
	}
	inboxKey := e.sealer(keys.LabelInboxSeal)
	chat, err := engine.NewChatID("1001")
	if err != nil {
		t.Fatal(err)
	}
	sender, err := engine.ParticipantFromAddress("+15550100001")
	if err != nil {
		t.Fatal(err)
	}
	thief := strings.Repeat("f", 32)
	for i := range iterations {
		e.exec("DELETE FROM inbox WHERE account_id = $1", e.acct.AccountID)
		e.exec("UPDATE runner_leases SET renewed_at = '-infinity' WHERE account_id = $1", e.acct.AccountID)
		clock := enginetest.NewClock()
		l := &lease{store: st, instance: fmt.Sprintf("%032x", i+1), clock: clock, log: logx.Discard()}
		if err := l.acquire(ctx); err != nil {
			t.Fatalf("iteration %d: acquire: %v", i, err)
		}
		f := newFence(time.Now, fenceWait)
		w, err := inbox.New(inbox.Options{
			Sealer:   inboxKey,
			Appender: inboxAppender{store: st},
			Links:    links.New(directChats{chats: kv.DirectChats()}),
			Timeout:  InboxTimeout,
			Context:  f.ctx,
		})
		if err != nil {
			t.Fatal(err)
		}
		var attempts, began, taken atomic.Int64
		sink := f.sink(func(ev engine.Event) bool {
			began.Add(1)
			return w.Handle(ev)
		}, func() {})
		held := runAsync(func() error { return l.hold(context.Background(), f) })
		stop := make(chan struct{})
		var wg sync.WaitGroup
		for g := range writers {
			wg.Go(func() {
				for n := 0; ; n++ {
					select {
					case <-stop:
						return
					default:
					}
					attempts.Add(1)
					if sink(engine.Message{Chat: chat, ID: fmt.Sprintf("m-%d-%d", g, n), Sender: sender, Text: "hammer"}) {
						taken.Add(1)
					}
				}
			})
		}
		enginetest.Eventually(t, func() bool { return taken.Load() >= writers }, "iteration %d: inserts to flow", i)
		e.exec("UPDATE runner_leases SET instance = $1, epoch = epoch + 1, renewed_at = clock_timestamp() WHERE account_id = $2", thief, e.acct.AccountID)
		clock.WaitTimer(t, LeaseEvery)
		clock.Advance(LeaseEvery)
		if err := wait(t, held); !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("iteration %d: hold = %v", i, err)
		}
		c := f.close(context.Background())
		after := attempts.Load()
		enginetest.Eventually(t, func() bool { return attempts.Load() >= after+writers }, "iteration %d: attempts after the close", i)
		close(stop)
		wg.Wait()
		rows := int64(e.count("SELECT count(*) FROM inbox WHERE account_id = $1", e.acct.AccountID))
		switch {
		case !c.Held:
			t.Fatalf("iteration %d: the fence did not close: %+v", i, c)
		case began.Load() != c.Writes:
			t.Fatalf("iteration %d: %d inserts began, %d before the fence closed", i, began.Load(), c.Writes)
		case rows < taken.Load() || rows > c.Writes:
			t.Fatalf("iteration %d: %d rows in the inbox, %d acknowledged, %d writes began before the fence closed", i, rows, taken.Load(), c.Writes)
		}
	}
}
