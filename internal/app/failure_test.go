package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/comms-broker/gm-runner/internal/engine/enginetest"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/keys"
	"github.com/comms-broker/gm-runner/internal/logx"
	"github.com/comms-broker/gm-runner/internal/store"
)

func TestRefusesToStart(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		setup func(e *env)
		want  error
	}{
		{"account row missing", func(e *env) { e.exec("DELETE FROM accounts WHERE id = $1", e.acct.AccountID) }, ErrAccountMissing},
		{"channel is not gm", func(e *env) { e.exec("UPDATE accounts SET channel = 'wa' WHERE id = $1", e.acct.AccountID) }, ErrWrongChannel},
		{"expected number differs", func(e *env) { e.vars["CB_EXPECTED_NUMBER"] = "15550100999" }, ErrNumberMismatch},
		{"sandbox account with the real engine", func(e *env) {
			e.exec("UPDATE accounts SET sandbox = true WHERE id = $1", e.acct.AccountID)
			e.vars["CB_ENGINE"] = "real"
		}, ErrSandboxReal},
		{"wrapped key is NULL", func(e *env) { e.exec("UPDATE accounts SET wrapped_key = NULL WHERE id = $1", e.acct.AccountID) }, ErrAccountDeleted},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			tc.setup(e)
			cfg, err := e.config()
			if err != nil {
				t.Fatal(err)
			}
			addrs := make(chan net.Addr, 2)
			out := &syncBuffer{}
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			err = run(ctx, cfg, out, e.testDeps(addrs))
			if !errors.Is(err, tc.want) {
				t.Fatalf("run = %v, want %v\n%s", err, tc.want, out.String())
			}
			if !strings.Contains(out.String(), `"event":"failed"`) {
				t.Fatalf("the refusal was not logged:\n%s", out.String())
			}
		})
	}
}

func TestDrainReturnsNilWithinTheTimeoutAndLeaksNoGoroutine(t *testing.T) {
	e := newEnv(t)
	steps := []any{conversation("1001", false, true, alice)}
	for i := range 20 {
		steps = append(steps, message("1001", fmt.Sprintf("m-%d", i), alice, "text"))
	}
	e.script(pairedScript(steps...))
	e.vars["CB_DRAIN_TIMEOUT"] = "5s"
	ignore := goleak.IgnoreCurrent()
	in := e.start()
	in.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	eventually(t, "some rows", func() bool { return len(e.inbox()) >= 5 })
	began := time.Now()
	if err := in.stop(); err != nil {
		t.Fatalf("Run = %v", err)
	}
	if took := time.Since(began); took > 5*time.Second {
		t.Fatalf("the drain took %v", took)
	}
	if in.logLines("drained") != 1 || !strings.Contains(in.logs(), `"clean":true`) {
		t.Fatalf("drain log:\n%s", in.logs())
	}
	goleak.VerifyNone(t, ignore)
}

func TestInboxInsertsAreRetriedWhenTheInboxConnectionIsKilled(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	const total = 60
	steps := []any{conversation("1001", false, true, alice)}
	var want []key
	for i := range total {
		id := fmt.Sprintf("m-%02d", i)
		steps = append(steps, message("1001", id, alice, "text "+id))
		want = append(want, key{"message", id})
	}
	script := pairedScript(steps...)
	script["interval_ms"] = 40
	e.script(script)
	in := e.start()
	in.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	eventually(t, "the first rows", func() bool { return len(e.inbox()) >= 10 })
	e.exec(fmt.Sprintf("ALTER ROLE %q CONNECTION LIMIT 0", e.acct.Role))
	killed := e.count("SELECT count(*) FROM (SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1 AND application_name = 'gm-runner-inbox') k", e.acct.Role)
	if killed != 1 {
		t.Fatalf("terminated %d inbox connections", killed)
	}
	time.Sleep(1500 * time.Millisecond)
	e.exec(fmt.Sprintf("ALTER ROLE %q CONNECTION LIMIT 4", e.acct.Role))
	eventually(t, "every scripted message", func() bool { return len(dedupe(messages(e.inbox()))) >= total })
	if got := dedupe(messages(e.inbox())); !slices.Equal(got, want) {
		t.Fatalf("messages after the kill\n got %v\nwant %v", got, want)
	}
	if in.logLines("inbox_refused") != 0 {
		t.Fatalf("an event was refused:\n%s", in.logs())
	}
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
}

func messages(envs []*runnerv1.InboxEnvelope) []key {
	var out []key
	for _, k := range keysOf(envs) {
		if k.kind == "message" {
			out = append(out, k)
		}
	}
	return out
}

func dedupe(ks []key) []key {
	var out []key
	seen := map[key]bool{}
	for _, k := range ks {
		if !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	return out
}

func TestNeverMoreThanFourDatabaseConnections(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	steps := []any{conversation("1001", false, true, alice)}
	for i := range 40 {
		steps = append(steps, message("1001", fmt.Sprintf("m-%d", i), alice, "text"))
	}
	script := map[string]any{"pair": map[string]any{"outcome": "success", "delay_ms": 100}, "steps": steps}
	script["send"] = map[string]any{"outcome": "sent"}
	e.script(script)
	e.vars["CB_SEND_BUDGET_PER_DAY"] = "1000"
	var (
		peak    atomic.Int64
		samples atomic.Int64
		stop    = make(chan struct{})
		wg      sync.WaitGroup
	)
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			n := int64(e.count("SELECT count(*) FROM pg_stat_activity WHERE usename = $1", e.acct.Role))
			samples.Add(1)
			for {
				old := peak.Load()
				if n <= old || peak.CompareAndSwap(old, n) {
					break
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
	in := e.start()
	if got := in.pairQR(); got[len(got)-1].GetSucceeded() == nil {
		t.Fatalf("pairing %v", got)
	}
	in.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	var calls sync.WaitGroup
	for i := range 8 {
		calls.Go(func() {
			_, _ = in.client.Send(in.ctx(), &runnerv1.SendRequest{SendId: fmt.Sprintf("snd_%016x", i), Chat: chat("1001"), Text: "hi"})
			_, _ = in.client.GetState(in.ctx(), &runnerv1.GetStateRequest{})
		})
	}
	calls.Wait()
	eventually(t, "every message", func() bool { return len(messages(e.inbox())) >= 40 })
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
	close(stop)
	wg.Wait()
	if p := peak.Load(); p > 4 || p < 3 {
		t.Fatalf("peak connections of the account login: %d over %d samples", p, samples.Load())
	}
	t.Logf("peak connections %d over %d samples", peak.Load(), samples.Load())
}

func TestSecondInstanceWaitsForTheLeaseAndTakesOver(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.script(pairedScript(conversation("1001", false, true, alice), map[string]any{"wait_ms": 10_000}, message("1001", "m-after", alice, "after the takeover")))
	first := e.start()
	first.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	eventually(t, "the first instance's row", func() bool { return len(e.inbox()) == 1 })
	second := e.startWith(func(*deps) {})
	deadline := time.Now().Add(30 * time.Second)
	for second.logLines("lease_held") == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("the second instance did not wait:\n%s", second.logs())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if st := second.state(); st.GetState() == runnerv1.EngineState_ENGINE_STATE_CONNECTED {
		t.Fatalf("the waiting instance reports %v", st)
	}
	time.Sleep(500 * time.Millisecond)
	if second.logLines("engine_started") != 0 || len(e.inbox()) != 1 {
		t.Fatal("the waiting instance opened its session")
	}
	if err := first.stop(); err != nil {
		t.Fatal(err)
	}
	second.ready()
	second.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	eventually(t, "the second instance's row", func() bool { return len(e.inbox()) == 2 })
	if got := keysOf(e.inbox()); got[0].kind != "contact" || got[1] != (key{"message", "m-after"}) {
		t.Fatalf("rows %v; want the first instance's contact row once and the second instance continuing with m-after", got)
	}
	if err := second.stop(); err != nil {
		t.Fatal(err)
	}
}

func TestWaitingInstanceLeavesTheConnectionsToTheRunningOne(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	const total = 300
	steps := []any{conversation("1001", false, true, alice)}
	var want []key
	for i := range total {
		id := fmt.Sprintf("m-%03d", i)
		steps = append(steps, message("1001", id, alice, "text "+id))
		want = append(want, key{"message", id})
	}
	script := pairedScript(steps...)
	script["interval_ms"] = 30
	e.script(script)
	first := e.start()
	first.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	eventually(t, "the first rows", func() bool { return len(e.inbox()) >= 5 })
	clock := enginetest.NewClock()
	second := e.startWith(func(d *deps) { d.clock = clock })
	eventually(t, "the second instance to wait for the lease", func() bool { return second.logLines("lease_held") > 0 })
	clock.WaitTimer(t, LeaseEvery)
	connections := func() int {
		return e.count("SELECT count(*) FROM pg_stat_activity WHERE usename = $1", e.acct.Role)
	}
	eventually(t, "the waiting instance to close its connections", func() bool { return connections() <= store.MaxConns })
	var (
		peak atomic.Int64
		stop = make(chan struct{})
		wg   sync.WaitGroup
	)
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if n := int64(connections()); n > peak.Load() {
				peak.Store(n)
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
	if killed := e.count("SELECT count(*) FROM (SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1 AND application_name = 'gm-runner-inbox') k", e.acct.Role); killed != 1 {
		t.Fatalf("terminated %d inbox connections", killed)
	}
	eventually(t, "every scripted message", func() bool { return len(dedupe(messages(e.inbox()))) >= total })
	close(stop)
	wg.Wait()
	if got := dedupe(messages(e.inbox())); !slices.Equal(got, want) {
		t.Fatalf("messages while the second instance waited\n got %v\nwant %v", got, want)
	}
	if first.logLines("inbox_refused") != 0 {
		t.Fatalf("an event was refused:\n%s", first.logs())
	}
	if p := peak.Load(); p > store.MaxConns {
		t.Fatalf("%d connections while the second instance waited, the running one may use %d", p, store.MaxConns)
	}
	if second.logLines("engine_started") != 0 {
		t.Fatal("the waiting instance opened its session")
	}
	if err := first.stop(); err != nil {
		t.Fatal(err)
	}
	clock.Advance(LeaseEvery)
	second.ready()
	second.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	if err := second.stop(); err != nil {
		t.Fatal(err)
	}
}

func TestLoserOfAStolenLeaseExitsWithoutWriting(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	steps := []any{conversation("1001", false, true, alice)}
	for i := range 400 {
		steps = append(steps, message("1001", fmt.Sprintf("m-%d", i), alice, "text"))
	}
	script := pairedScript(steps...)
	script["interval_ms"] = 25
	e.script(script)
	clock := enginetest.NewClock()
	in := e.startWith(func(d *deps) { d.clock = clock })
	in.ready()
	in.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	eventually(t, "rows to flow", func() bool { return len(e.inbox()) >= 5 })
	thief := strings.Repeat("f", 32)
	e.exec("UPDATE runner_leases SET instance = $1, epoch = epoch + 1, renewed_at = clock_timestamp() WHERE account_id = $2", thief, e.acct.AccountID)
	clock.WaitTimer(t, LeaseEvery)
	clock.Advance(LeaseEvery)
	err := in.wait()
	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("Run = %v, want ErrLeaseLost\n%s", err, in.logs())
	}
	e.assertNothingWrittenAfter(in.fencedAt())
	rows := len(e.inbox())
	devices := e.count("SELECT count(*) FROM device_store WHERE account_id = $1", e.acct.AccountID)
	time.Sleep(500 * time.Millisecond)
	if len(e.inbox()) != rows || rows >= 401 {
		t.Fatalf("rows %d then %d after the loser exited", rows, len(e.inbox()))
	}
	if e.count("SELECT count(*) FROM device_store WHERE account_id = $1", e.acct.AccountID) != devices {
		t.Fatal("the loser changed the device store")
	}
	if e.count("SELECT count(*) FROM runner_leases WHERE account_id = $1 AND instance = $2 AND renewed_at > '-infinity'", e.acct.AccountID, thief) != 1 {
		t.Fatal("the loser released the thief's lease")
	}
	lost := strings.Index(in.logs(), `"event":"lease_lost"`)
	if lost < 0 || strings.Contains(in.logs()[lost:], `"event":"session_saved"`) {
		t.Fatalf("lease loss log:\n%s", in.logs())
	}
}

func TestLogRedactKeyTagsIDs(t *testing.T) {
	e := newEnv(t)
	logx.SetRedactKey(nil)
	in := e.start()
	got := logx.ID("m-1")
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
	m, err := keys.FromBytes(e.master)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := m.Subkey(keys.LabelLogRedact)
	if err != nil {
		t.Fatal(err)
	}
	logx.SetRedactKey(sub)
	if want := logx.ID("m-1"); got != want || !strings.HasPrefix(got, "#") {
		t.Fatalf("tag after a start %q, want %q under the log-redact subkey", got, want)
	}
}

func (in *instance) fencedAt() time.Time {
	in.t.Helper()
	for line := range strings.SplitSeq(in.logs(), "\n") {
		if !strings.Contains(line, `"event":"lease_lost"`) {
			continue
		}
		var v struct {
			FencedAt time.Time `json:"fenced_at"`
		}
		if err := json.Unmarshal([]byte(line), &v); err != nil || v.FencedAt.IsZero() {
			in.t.Fatalf("lease loss without the fence instant: %v\n%s", err, line)
		}
		return v.FencedAt
	}
	in.t.Fatalf("no lease loss logged\n%s", in.logs())
	return time.Time{}
}

func (e *env) assertNothingWrittenAfter(fenced time.Time) {
	e.t.Helper()
	if n := e.count("SELECT count(*) FROM inbox WHERE account_id = $1 AND received_at >= $2", e.acct.AccountID, fenced); n != 0 {
		e.t.Fatalf("%d inbox rows written after the fence closed at %v", n, fenced)
	}
	if n := e.count("SELECT count(*) FROM device_store WHERE account_id = $1 AND updated_at >= $2", e.acct.AccountID, fenced); n != 0 {
		e.t.Fatalf("%d device-store rows written after the fence closed at %v", n, fenced)
	}
}

func (e *env) stallInbox() {
	e.t.Helper()
	e.exec(fmt.Sprintf("ALTER ROLE %q CONNECTION LIMIT 0", e.acct.Role))
	e.t.Cleanup(func() { e.exec(fmt.Sprintf("ALTER ROLE %q CONNECTION LIMIT 4", e.acct.Role)) })
	if killed := e.count("SELECT count(*) FROM (SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1 AND application_name = 'gm-runner-inbox') k", e.acct.Role); killed != 1 {
		e.t.Fatalf("terminated %d inbox connections", killed)
	}
}

func TestLeaseStolenDuringTheDrainWritesNothingAndFails(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	steps := []any{conversation("1001", false, true, alice)}
	for i := range 400 {
		steps = append(steps, message("1001", fmt.Sprintf("m-%d", i), alice, "text"))
	}
	script := pairedScript(steps...)
	script["interval_ms"] = 25
	e.script(script)
	clock := enginetest.NewClock()
	in := e.startWith(func(d *deps) { d.clock = clock })
	in.ready()
	in.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	eventually(t, "rows to flow", func() bool { return len(e.inbox()) >= 5 })
	e.stallInbox()
	time.Sleep(300 * time.Millisecond)
	rows, devices, saves := len(e.inbox()), e.deviceRows(), in.logLines("session_saved")
	in.cancel()
	eventually(t, "the drain to start", func() bool { return in.logLines("drain") > 0 })
	thief := strings.Repeat("f", 32)
	e.exec("UPDATE runner_leases SET instance = $1, epoch = epoch + 1, renewed_at = clock_timestamp() WHERE account_id = $2", thief, e.acct.AccountID)
	clock.WaitTimer(t, LeaseEvery)
	clock.Advance(LeaseEvery)
	err := in.wait()
	e.exec(fmt.Sprintf("ALTER ROLE %q CONNECTION LIMIT 4", e.acct.Role))
	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("Run = %v, want ErrLeaseLost\n%s", err, in.logs())
	}
	e.assertNothingWrittenAfter(in.fencedAt())
	time.Sleep(500 * time.Millisecond)
	if got := len(e.inbox()); got != rows {
		t.Fatalf("inbox rows %d at the drain, %d after the lease was lost", rows, got)
	}
	if e.deviceRows() != devices || in.logLines("session_saved") != saves {
		t.Fatalf("the device store was written after the lease was lost\n%s", in.logs())
	}
	if e.count("SELECT count(*) FROM runner_leases WHERE account_id = $1 AND instance = $2", e.acct.AccountID, thief) != 1 {
		t.Fatal("the loser released the thief's lease")
	}
}

func TestDrainWithAStuckInboxEndsWithinTheTimeout(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	steps := []any{conversation("1001", false, true, alice)}
	for i := range 400 {
		steps = append(steps, message("1001", fmt.Sprintf("m-%d", i), alice, "text"))
	}
	script := pairedScript(steps...)
	script["interval_ms"] = 25
	e.script(script)
	const timeout = 5 * time.Second
	e.vars["CB_DRAIN_TIMEOUT"] = timeout.String()
	in := e.start()
	in.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	eventually(t, "rows to flow", func() bool { return len(e.inbox()) >= 5 })
	e.stallInbox()
	time.Sleep(300 * time.Millisecond)
	began := time.Now()
	if err := in.stop(); err != nil {
		t.Fatalf("Run = %v\n%s", err, in.logs())
	}
	if took := time.Since(began); took > timeout+time.Second {
		t.Fatalf("the drain took %v with CB_DRAIN_TIMEOUT=%v\n%s", took, timeout, in.logs())
	}
	if in.logLines("drain_timeout") != 1 || !strings.Contains(in.logs(), `"clean":false`) {
		t.Fatalf("drain log:\n%s", in.logs())
	}
}
