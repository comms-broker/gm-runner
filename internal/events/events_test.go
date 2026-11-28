package events_test

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/events"
	eventsv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/events/v1"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/metrics"
	"github.com/comms-broker/gm-runner/internal/rpc"
)

var update = flag.Bool("update", false, "rewrite the golden files")

const (
	tenant  = "ten_0123456789abcdef"
	account = "acc_fedcba9876543210"
)

var fixedTime = time.Date(2026, 11, 28, 10, 30, 0, 123000000, time.UTC)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func fixedBuilder() events.Builder {
	return events.Builder{TenantID: tenant, AccountID: account, RunnerVersion: "v1.2.3", Now: func() time.Time { return fixedTime }, NewID: func() string { return "evt_0123456789abcdef0123456789abcdef" }}
}

func TestGoldenEvents(t *testing.T) {
	b := fixedBuilder()
	exp := fixedTime.Add(30 * time.Second)
	cases := map[string]*eventsv1.Event{
		"engine_state_unpaired":           b.EngineState(engine.Status{State: engine.StateUnpaired}),
		"engine_state_connecting":         b.EngineState(engine.Status{State: engine.StateConnecting, Paired: true}),
		"engine_state_connected":          b.EngineState(engine.Status{State: engine.StateConnected, Paired: true}),
		"engine_state_disconnected":       b.EngineState(engine.Status{State: engine.StateDisconnected, Reason: engine.ReasonReplaced, Paired: true}),
		"engine_state_restart_budget":     b.EngineState(engine.Status{State: engine.StateDisconnected, Reason: engine.ReasonRestartBudget}),
		"engine_state_shutdown":           b.EngineState(engine.Status{State: engine.StateDisconnected, Reason: engine.Reason("shutdown"), Paired: true}),
		"pairing_qr":                      b.PairingQR(exp),
		"pairing_succeeded":               b.PairingSucceeded(),
		"pairing_rejected":                b.PairingRejected(runnerv1.PairRejection_PAIR_REJECTION_OWNER_MISMATCH),
		"pairing_rejected_already":        b.PairingRejected(runnerv1.PairRejection_PAIR_REJECTION_ALREADY_PAIRED),
		"pairing_rejected_unspecified":    b.PairingRejected(runnerv1.PairRejection_PAIR_REJECTION_UNSPECIFIED),
		"pairing_rejected_unsupported":    b.PairingRejected(runnerv1.PairRejection_PAIR_REJECTION_UNSUPPORTED_METHOD),
		"pairing_rejected_out_of_range":   b.PairingRejected(runnerv1.PairRejection(77)),
		"engine_state_unknown_reason":     b.EngineState(engine.Status{State: engine.StateDisconnected, Reason: "mystery"}),
		"engine_state_connected_reasoned": b.EngineState(engine.Status{State: engine.StateConnected, Reason: engine.ReasonReplaced, Paired: true}),
	}
	for name, ev := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := events.Marshal(ev)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join("testdata", name+".json")
			if *update {
				if err := os.WriteFile(path, append(got, '\n'), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			want, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, bytes.TrimSpace(want)) {
				t.Fatalf("got  %s\nwant %s", got, want)
			}
			var back eventsv1.Event
			if err := protojson.Unmarshal(want, &back); err != nil {
				t.Fatalf("the golden file does not parse as an Event: %v", err)
			}
			if !strings.HasPrefix(back.GetId(), "evt_") || back.GetTenantId() != tenant || back.GetAccountId() != account || !back.GetTime().AsTime().Equal(fixedTime) {
				t.Fatalf("envelope = %v", &back)
			}
			if oneofType(&back) != back.GetType() {
				t.Fatalf("type %q with data %T", back.GetType(), back.GetData())
			}
		})
	}
}

func oneofType(ev *eventsv1.Event) string {
	switch ev.GetData().(type) {
	case *eventsv1.Event_EngineState:
		return events.TypeEngineState
	case *eventsv1.Event_PairingQr:
		return events.TypePairingQR
	case *eventsv1.Event_PairingSucceeded:
		return events.TypePairingSucceeded
	case *eventsv1.Event_PairingRejected:
		return events.TypePairingRejected
	}
	return ""
}

func TestEventIDs(t *testing.T) {
	seen := map[string]bool{}
	for range 100 {
		id := events.NewID()
		if len(id) != 36 || !strings.HasPrefix(id, "evt_") || strings.Trim(id[4:], "0123456789abcdef") != "" || seen[id] {
			t.Fatalf("bad or repeated id %q", id)
		}
		seen[id] = true
	}
	ev := events.Builder{TenantID: tenant, AccountID: account}.PairingSucceeded()
	if !strings.HasPrefix(ev.GetId(), "evt_") || ev.GetTime() == nil {
		t.Fatalf("default builder = %v", ev)
	}
}

func TestStateAndRejectionStrings(t *testing.T) {
	for r, want := range map[runnerv1.PairRejection]string{
		runnerv1.PairRejection_PAIR_REJECTION_OWNER_MISMATCH:     "owner_mismatch",
		runnerv1.PairRejection_PAIR_REJECTION_TIMEOUT:            "timeout",
		runnerv1.PairRejection_PAIR_REJECTION_CANCELLED:          "cancelled",
		runnerv1.PairRejection_PAIR_REJECTION_ALREADY_PAIRED:     "already_paired",
		runnerv1.PairRejection_PAIR_REJECTION_UNSUPPORTED_METHOD: "unsupported_method",
		runnerv1.PairRejection_PAIR_REJECTION_ENGINE_ERROR:       "engine_error",
	} {
		if got := events.RejectionString(r); got != want {
			t.Errorf("RejectionString(%v) = %q", r, got)
		}
	}
	for _, r := range []engine.Reason{engine.ReasonLoggedOut, engine.ReasonReplaced, "temporary_ban", "cat_refresh", engine.ReasonConnectFailure, engine.ReasonOwnerMismatch, engine.ReasonPhoneUnreachable, engine.ReasonOutdated, engine.ReasonRestartBudget} {
		if events.ReasonString(r) != string(r) {
			t.Errorf("ReasonString(%q) dropped a listed reason", r)
		}
	}
	if events.ReasonString(engine.Reason("shutdown")) != "" || events.StateString("odd") != "" {
		t.Error("an unlisted value passed through")
	}
}

type put struct {
	source, detailType string
	detail             []byte
}

type recordingBus struct {
	mu    sync.Mutex
	puts  []put
	fail  func(n int) error
	block chan struct{}
	calls int
}

func (b *recordingBus) Put(ctx context.Context, source, detailType string, detail []byte) error {
	b.mu.Lock()
	b.calls++
	n := b.calls
	block, fail := b.block, b.fail
	b.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if fail != nil {
		if err := fail(n); err != nil {
			return err
		}
	}
	b.mu.Lock()
	b.puts = append(b.puts, put{source, detailType, bytes.Clone(detail)})
	b.mu.Unlock()
	return nil
}

func (b *recordingBus) snapshot() []put {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]put(nil), b.puts...)
}

func (b *recordingBus) callCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.calls
}

func newPublisher(t *testing.T, bus events.Bus, mutate func(*events.Options)) *events.Publisher {
	t.Helper()
	o := events.Options{Bus: bus, TenantID: tenant, AccountID: account, RunnerVersion: "v1.2.3"}
	if mutate != nil {
		mutate(&o)
	}
	p, err := events.New(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func flush(t *testing.T, p *events.Publisher) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
}

func decode(t *testing.T, p put) *eventsv1.Event {
	t.Helper()
	var ev eventsv1.Event
	if err := protojson.Unmarshal(p.detail, &ev); err != nil {
		t.Fatal(err)
	}
	if p.source != events.Source || p.detailType != ev.GetType() {
		t.Fatalf("source %q detail-type %q for %q", p.source, p.detailType, ev.GetType())
	}
	return &ev
}

func describe(ev *eventsv1.Event) string {
	switch d := ev.GetData().(type) {
	case *eventsv1.Event_EngineState:
		return "state:" + d.EngineState.GetState() + "/" + d.EngineState.GetReason()
	case *eventsv1.Event_PairingRejected:
		return "rejected:" + d.PairingRejected.GetReason()
	}
	return ev.GetType()
}

func TestNewValidates(t *testing.T) {
	for name, o := range map[string]events.Options{
		"no bus":     {TenantID: tenant, AccountID: account},
		"no tenant":  {Bus: &recordingBus{}, AccountID: account},
		"no account": {Bus: &recordingBus{}, TenantID: tenant},
	} {
		if _, err := events.New(o); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestPublishesInOrderWithoutSecrets(t *testing.T) {
	bus := &recordingBus{}
	reg := metrics.NewRegistry()
	p := newPublisher(t, bus, func(o *events.Options) { o.Metrics = events.NewMetrics(reg) })
	pairing := rpc.NewPairing()
	tee, err := events.NewTee(p, pairing)
	if err != nil {
		t.Fatal(err)
	}
	tee.StateChanged(engine.Status{State: engine.StateUnpaired})
	tee.PairingQR("QRSECRET-payload", fixedTime)
	tee.PairingEmoji("🦊EMOJISECRET", fixedTime)
	p.PairingIssued(fixedTime)
	tee.PairingRejected(engine.RejectTimeout)
	p.PairingRefused(runnerv1.PairRejection_PAIR_REJECTION_ALREADY_PAIRED)
	tee.PairingSucceeded("15550100001")
	tee.StateChanged(engine.Status{State: engine.StateConnecting, Paired: true})
	tee.StateChanged(engine.Status{State: engine.StateDisconnected, Reason: engine.Reason("shutdown"), Paired: true})
	tee.LogoutFailed(1)
	tee.SessionChanged()
	flush(t, p)
	var got []string
	for _, pt := range bus.snapshot() {
		ev := decode(t, pt)
		got = append(got, describe(ev))
		for _, secret := range []string{"QRSECRET", "EMOJISECRET", "🦊", "15550100001", "5550100001"} {
			if bytes.Contains(pt.detail, []byte(secret)) {
				t.Fatalf("event %s carries a secret: %s", ev.GetType(), pt.detail)
			}
		}
	}
	want := []string{"state:unpaired/", "pairing.qr", "rejected:timeout", "rejected:already_paired", "pairing.succeeded", "state:connecting/", "state:disconnected/"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("published %v, want %v", got, want)
	}
	var text bytes.Buffer
	_ = reg.WriteText(&text)
	if !strings.Contains(text.String(), `commsbroker_runner_events_total{type="engine.state",result="published"} 3`) {
		t.Fatalf("metrics:\n%s", text.String())
	}
}

func TestOverflowReplacesTheOldestState(t *testing.T) {
	bus := &recordingBus{block: make(chan struct{})}
	p := newPublisher(t, bus, func(o *events.Options) { o.Capacity = 4 })
	p.PairingSucceeded("")
	eventually(t, "the first put to start", func() bool { return bus.callCount() == 1 })
	p.StateChanged(engine.Status{State: engine.StateConnecting})
	p.PairingRejected(engine.RejectTimeout)
	p.StateChanged(engine.Status{State: engine.StateConnected})
	p.PairingIssued(fixedTime)
	p.StateChanged(engine.Status{State: engine.StateDisconnected, Reason: engine.ReasonReplaced})
	p.StateChanged(engine.Status{State: engine.StateUnpaired})
	close(bus.block)
	flush(t, p)
	var got []string
	for _, pt := range bus.snapshot() {
		got = append(got, describe(decode(t, pt)))
	}
	want := []string{"pairing.succeeded", "rejected:timeout", "pairing.qr", "state:disconnected/replaced", "state:unpaired/"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("published %v, want %v", got, want)
	}
}

func TestOverflowKeepsPairingEvents(t *testing.T) {
	bus := &recordingBus{block: make(chan struct{})}
	p := newPublisher(t, bus, func(o *events.Options) { o.Capacity = 3 })
	p.PairingSucceeded("")
	eventually(t, "the first put to start", func() bool { return bus.callCount() == 1 })
	p.PairingRejected(engine.RejectTimeout)
	p.PairingRejected(engine.RejectCancelled)
	p.PairingRejected(engine.RejectOwnerMismatch)
	p.PairingRejected(engine.RejectEngineError)
	p.StateChanged(engine.Status{State: engine.StateUnpaired})
	close(bus.block)
	flush(t, p)
	var got []string
	for _, pt := range bus.snapshot() {
		got = append(got, describe(decode(t, pt)))
	}
	want := []string{"pairing.succeeded", "rejected:timeout", "rejected:cancelled", "rejected:owner_mismatch"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("published %v, want %v", got, want)
	}
}

func TestDefaultCapacity(t *testing.T) {
	bus := &recordingBus{block: make(chan struct{})}
	p := newPublisher(t, bus, nil)
	p.PairingSucceeded("")
	eventually(t, "the first put to start", func() bool { return bus.callCount() == 1 })
	for range events.DefaultCapacity + 10 {
		p.PairingIssued(fixedTime)
	}
	close(bus.block)
	flush(t, p)
	if n := len(bus.snapshot()); n != events.DefaultCapacity+1 {
		t.Fatalf("published %d events", n)
	}
}

type fakeClock struct{ waits chan wait }

type wait struct {
	d  time.Duration
	ch chan time.Time
}

func (c *fakeClock) Now() time.Time { return fixedTime }

func (c *fakeClock) After(d time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	c.waits <- wait{d, ch}
	return ch
}

type permanent struct{}

func (permanent) Error() string   { return "permanent" }
func (permanent) Retryable() bool { return false }

func TestRetriesWithCappedBackoff(t *testing.T) {
	clock := &fakeClock{waits: make(chan wait, 16)}
	bus := &recordingBus{fail: func(n int) error {
		if n <= 6 {
			return errors.New("throttled")
		}
		return nil
	}}
	p := newPublisher(t, bus, func(o *events.Options) {
		o.Clock = clock
		o.BackoffBase = 100 * time.Millisecond
		o.BackoffCap = time.Second
	})
	p.StateChanged(engine.Status{State: engine.StateConnected, Paired: true})
	p.PairingSucceeded("")
	var delays []time.Duration
	for range 6 {
		w := <-clock.waits
		delays = append(delays, w.d)
		w.ch <- fixedTime
	}
	flush(t, p)
	want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, time.Second, time.Second}
	for i := range want {
		if delays[i] != want[i] {
			t.Fatalf("delays = %v, want %v", delays, want)
		}
	}
	puts := bus.snapshot()
	if len(puts) != 2 || decode(t, puts[0]).GetType() != events.TypeEngineState || decode(t, puts[1]).GetType() != events.TypePairingSucceeded {
		t.Fatalf("puts = %d", len(puts))
	}
	first, second := decode(t, puts[0]).GetId(), decode(t, puts[1]).GetId()
	if first == second {
		t.Fatal("ids repeat")
	}
}

func TestPermanentFailuresAreDropped(t *testing.T) {
	bus := &recordingBus{fail: func(n int) error {
		if n == 1 {
			return permanent{}
		}
		return nil
	}}
	p := newPublisher(t, bus, nil)
	p.PairingSucceeded("")
	p.PairingIssued(fixedTime)
	flush(t, p)
	if puts := bus.snapshot(); len(puts) != 1 || decode(t, puts[0]).GetType() != events.TypePairingQR {
		t.Fatalf("puts = %v", puts)
	}
}

func TestDefaultRetryable(t *testing.T) {
	cases := map[error]bool{
		errors.New("x"):          true,
		context.DeadlineExceeded: true,
		context.Canceled:         false,
		permanent{}:              false,
		errors.Join(errors.New("w"), permanent{}): false,
	}
	for err, want := range cases {
		if events.DefaultRetryable(err) != want {
			t.Errorf("DefaultRetryable(%v) != %v", err, want)
		}
	}
}

func TestPanickingBusDoesNotKillThePublisher(t *testing.T) {
	bus := &recordingBus{fail: func(n int) error {
		if n == 1 {
			panic("bus bug")
		}
		return nil
	}}
	p := newPublisher(t, bus, nil)
	p.PairingSucceeded("")
	p.PairingIssued(fixedTime)
	flush(t, p)
	if puts := bus.snapshot(); len(puts) != 1 {
		t.Fatalf("puts = %d", len(puts))
	}
}

func TestFlushAndClose(t *testing.T) {
	bus := &recordingBus{block: make(chan struct{})}
	p := newPublisher(t, bus, nil)
	flush(t, p)
	p.PairingSucceeded("")
	p.PairingIssued(fixedTime)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := p.Flush(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Flush with a blocked bus = %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.Flush(context.Background()); !errors.Is(err, events.ErrClosed) {
		t.Fatalf("Flush after Close = %v", err)
	}
	p.StateChanged(engine.Status{State: engine.StateUnpaired})
	if bus.callCount() != 1 || len(bus.snapshot()) != 0 {
		t.Fatalf("calls = %d", bus.callCount())
	}
	idle := newPublisher(t, &recordingBus{}, nil)
	idle.PairingSucceeded("")
	flush(t, idle)
	_ = idle.Close()
	if err := idle.Flush(context.Background()); err != nil {
		t.Fatalf("Flush after a drained Close = %v", err)
	}
}

func TestEnqueueNeverBlocks(t *testing.T) {
	bus := &recordingBus{block: make(chan struct{})}
	p := newPublisher(t, bus, func(o *events.Options) { o.Capacity = 2 })
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 10000 {
			p.StateChanged(engine.Status{State: engine.StateConnecting})
			p.PairingIssued(fixedTime)
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("enqueue blocked")
	}
	close(bus.block)
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}
