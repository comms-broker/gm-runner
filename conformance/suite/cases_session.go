// SPDX-License-Identifier: Apache-2.0

package suite

import (
	"context"
	"fmt"
	"slices"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const (
	leaseTakeover = 45 * time.Second
	drainLimit    = 120 * time.Second
	drainWellIn   = 30 * time.Second
	memoryLimit   = 128 << 20
	jitterSlack   = 300 * time.Millisecond
	leaseRenewal  = 10 * time.Second
	leaseSlack    = 2 * time.Second
	restartLimit  = 10 * time.Second
	leaseExit     = 10 * time.Second
	dialPoll      = 10 * time.Millisecond

	connectAttempts = "commsbroker_runner_connect_attempts_total"
)

func (a *Account) eventsSince(t testing.TB, since time.Time) []event {
	var out []event
	for _, e := range a.events(t) {
		if e.DetailType == "engine.state" && !e.GetTime().AsTime().Before(since) {
			out = append(out, e)
		}
	}
	return out
}

func states(evs []event) []string {
	out := make([]string, len(evs))
	for i, e := range evs {
		out[i] = e.GetEngineState().GetState()
		if r := e.GetEngineState().GetReason(); r != "" {
			out[i] += "(" + r + ")"
		}
	}
	return out
}

func within(t testing.TB, what string, d, lo, hi time.Duration) {
	t.Helper()
	t.Logf("%s: %s", what, d)
	if d < lo || d > hi+jitterSlack {
		t.Errorf("%s took %s, want %s to %s", what, d, lo, hi)
	}
}

func testReconnectBackoff(t *testing.T, w *world) {
	t.Run("drop", func(t *testing.T) {
		t.Parallel()
		a, r, sc := w.paired(t, Plan{Steps: []Step{{Messages: 2}, {Disconnect: true}, {Messages: 2}}}, startOptions{})
		a.waitRows(t, waitDefault, len(sc.Inbox))
		w.checkEnvelopes(t, a.envelopes(t), sc.Inbox)
		var evs []event
		eventually(t, waitDefault, "connected, connecting and connected again", func() (bool, string) {
			evs = a.eventsSince(t, r.started)
			s := states(evs)
			i := slices.Index(s, "connected")
			return i >= 0 && len(s) > i+2 && s[i+1] == "connecting" && s[i+2] == "connected", fmt.Sprint(s)
		})
		i := slices.Index(states(evs), "connected")
		within(t, "reconnect after a drop", evs[i+2].GetTime().AsTime().Sub(evs[i+1].GetTime().AsTime()), time.Second, 2*time.Second)
	})
	t.Run("connect failures", func(t *testing.T) {
		t.Parallel()
		a, r, _ := w.paired(t, Plan{}, startOptions{})
		r.stop()
		sc := w.p.Script(Plan{ConnectFailures: 2, Steps: []Step{{Messages: 3}}})
		again := a.start(t, sc, startOptions{})
		dials := again.dials(connectTimeout, 3)
		again.waitConnected(connectTimeout)
		a.waitRows(t, waitDefault, len(sc.Inbox))
		w.checkEnvelopes(t, a.envelopes(t), sc.Inbox)
		if n := again.metrics()[connectAttempts]; n != 3 {
			t.Errorf("%s = %v after two failed connects and the third, want 3", connectAttempts, n)
		}
		between(t, "the first retry", dials[0], dials[1], time.Second, 2*time.Second)
		between(t, "the second retry", dials[1], dials[2], 2*time.Second, 4*time.Second)
	})
}

type dial struct{ after, seen time.Time }

func (r *Runner) dials(timeout time.Duration, n int) []dial {
	r.t.Helper()
	out := make([]dial, 0, n)
	last := r.started
	deadline := time.Now().Add(timeout)
	for len(out) < n {
		polled := time.Now()
		count := int(r.metrics()[connectAttempts])
		seen := time.Now()
		for len(out) < min(count, n) {
			out = append(out, dial{after: last, seen: seen})
		}
		last = polled
		if seen.After(deadline) {
			r.t.Fatalf("%s reached %d of %d within %s", connectAttempts, len(out), n, timeout)
		}
		time.Sleep(dialPoll)
	}
	return out
}

func between(t testing.TB, what string, from, to dial, lo, hi time.Duration) {
	t.Helper()
	shortest, longest := to.after.Sub(from.seen), to.seen.Sub(from.after)
	t.Logf("%s: between %s and %s", what, shortest, longest)
	if longest < lo || shortest > hi+jitterSlack {
		t.Errorf("%s took between %s and %s, want %s to %s", what, shortest, longest, lo, hi)
	}
}

func testStops(t *testing.T, w *world) {
	for _, reason := range w.p.StopReasons {
		t.Run(reasonName(reason), func(t *testing.T) {
			t.Parallel()
			a, r, sc := w.paired(t, Plan{Steps: []Step{{Messages: 1}, {Stop: reason}, {Messages: 1}}}, startOptions{})
			r.waitState(waitDefault, runnerv1.EngineState_ENGINE_STATE_DISCONNECTED, reason)
			holds(t, 3*time.Second, "disconnected("+reasonName(reason)+")", func() (bool, string) {
				st, err := r.state()
				n := a.inboxCount(t)
				return err == nil && st.GetState() == runnerv1.EngineState_ENGINE_STATE_DISCONNECTED && st.GetReason() == reason && n == sc.Marks[0],
					fmt.Sprintf("%s, %d rows", describeStatus(st), n)
			})
			a.waitEvent(t, waitDefault, "engine.state disconnected("+reasonName(reason)+")", isState("disconnected", reasonName(reason)))
			if reason == runnerv1.DisconnectReason_DISCONNECT_REASON_LOGGED_OUT {
				a.waitEmptyStore(t)
				if st, err := r.state(); err != nil || st.GetPaired() {
					t.Errorf("after logged_out the status is %s, %v; want paired=false", describeStatus(st), err)
				}
				return
			}
			ctx, cancel := r.ctx()
			defer cancel()
			resp, err := r.Client.Reconnect(ctx, &runnerv1.ReconnectRequest{})
			if err != nil {
				t.Fatalf("Reconnect: %v", err)
			}
			t.Logf("Reconnect answered %s", describeStatus(resp.GetStatus()))
			r.waitConnected(connectTimeout)
			a.waitRows(t, waitDefault, len(sc.Inbox))
			w.checkEnvelopes(t, a.envelopes(t), sc.Inbox)
		})
	}
}

func testPhoneUnreachable(t *testing.T, w *world) {
	a, r, sc := w.paired(t, Plan{Steps: []Step{{Messages: 1}, {PhoneUnreachable: 3 * time.Second}, {Messages: 1}}}, startOptions{})
	r.waitState(waitDefault, runnerv1.EngineState_ENGINE_STATE_DISCONNECTED, runnerv1.DisconnectReason_DISCONNECT_REASON_PHONE_UNREACHABLE)
	r.waitConnected(connectTimeout)
	a.waitRows(t, waitDefault, len(sc.Inbox))
}

func (a *Account) ids(t testing.TB) map[string]int {
	out := map[string]int{}
	for _, row := range a.envelopes(t) {
		if m := row.env.GetMessage(); m != nil {
			out[m.GetId()]++
		}
	}
	return out
}

func (a *Account) waitScriptOnce(t testing.TB, timeout time.Duration, sc Scenario) {
	t.Helper()
	eventually(t, timeout, "every scripted message exactly once", func() (bool, string) {
		ids := a.ids(t)
		missing := 0
		for _, env := range sc.Inbox {
			id := env.GetMessage().GetId()
			if ids[id] > 1 {
				t.Fatalf("message %s is in the inbox %d times: an event acknowledged before the restart was written again", id, ids[id])
			}
			if ids[id] == 0 {
				missing++
			}
		}
		return missing == 0, fmt.Sprintf("%d of %d scripted messages missing", missing, len(sc.Inbox))
	})
}

func (a *Account) connectsSince(t testing.TB, since time.Time) []string {
	var out []string
	for _, s := range states(a.eventsSince(t, since)) {
		if s == "connecting" || s == "connected" {
			out = append(out, s)
		}
	}
	return out
}

func (a *Account) startTimed(t *testing.T, sc Scenario, o startOptions, limit time.Duration, what string) *Runner {
	t.Helper()
	o.noHealth = true
	r := a.start(t, sc, o)
	r.waitConnected(limit)
	took := time.Since(r.started)
	t.Logf("%s: connected %s after the start", what, took)
	if took > limit {
		t.Errorf("%s: connected %s after the start, want under %s", what, took, limit)
	}
	return r
}

func testStatelessRestart(t *testing.T, w *world) {
	a, r, sc := w.paired(t, Plan{Steps: []Step{{Messages: 3}, {Wait: 5 * time.Second}, {Messages: 3}}}, startOptions{})
	a.waitRows(t, waitDefault, sc.Marks[0])
	holds(t, time.Second, "the first instance idle in the scripted wait", func() (bool, string) {
		n := a.inboxCount(t)
		return n == sc.Marks[0], fmt.Sprintf("%d rows", n)
	})
	r.crash()
	second := a.startTimed(t, sc, startOptions{}, leaseTakeover, "a start after a SIGKILL")
	if st, err := second.state(); err != nil || !st.GetPaired() {
		t.Errorf("the restarted runner reports %s, %v; want paired", describeStatus(st), err)
	}
	a.waitScriptOnce(t, waitDefault, sc)
	second.stop()
	a.startTimed(t, sc, startOptions{}, restartLimit, "a start after a drain")
}

func testRestartBudget(t *testing.T, w *world) {
	for _, guard := range []bool{true, false} {
		t.Run(fmt.Sprintf("CB_RESTART_BUDGET=%v", guard), func(t *testing.T) {
			t.Parallel()
			env := map[string]string{}
			if guard {
				env["CB_RESTART_BUDGET"] = "1"
			}
			plan := Plan{Steps: []Step{{Messages: 1}}}
			a, r, sc := w.paired(t, plan, startOptions{env: env})
			a.waitRows(t, waitDefault, len(sc.Inbox))
			for range 5 {
				r.stop()
				r = a.start(t, sc, startOptions{env: env})
				r.waitConnected(connectTimeout)
			}
			r.stop()
			rows := a.inboxCount(t)
			seventh := a.start(t, sc, startOptions{env: env})
			if !guard {
				seventh.waitConnected(connectTimeout)
				return
			}
			seventh.waitState(waitDefault, runnerv1.EngineState_ENGINE_STATE_DISCONNECTED, runnerv1.DisconnectReason_DISCONNECT_REASON_RESTART_BUDGET)
			holds(t, 3*time.Second, "disconnected(restart_budget) without a connection", func() (bool, string) {
				st, err := seventh.state()
				n := a.inboxCount(t)
				c := a.connectsSince(t, seventh.started)
				return err == nil && st.GetReason() == runnerv1.DisconnectReason_DISCONNECT_REASON_RESTART_BUDGET && n == rows && len(c) == 0,
					fmt.Sprintf("%s, %d rows, engine.state %v since the start", describeStatus(st), n, c)
			})
		})
	}
}

func testDrain(t *testing.T, w *world) {
	a, r, sc := w.paired(t, Plan{Interval: 20 * time.Millisecond, Steps: []Step{{Messages: 600}}}, startOptions{})
	eventually(t, waitDefault, "the script to be under way", func() (bool, string) {
		n := a.inboxCount(t)
		return n >= 50, fmt.Sprintf("%d rows", n)
	})
	r.kill(syscall.SIGTERM)
	code, took, ok := r.waitExit(drainLimit)
	if !ok {
		t.Fatalf("the runner did not exit within %s of SIGTERM", drainLimit)
	}
	t.Logf("drained in %s", took)
	if code != 0 || took > drainWellIn {
		t.Errorf("after SIGTERM the runner exited %d in %s; want 0 well under %s", code, took, drainLimit)
	}
	prefix := a.envelopes(t)
	if len(prefix) >= len(sc.Inbox) {
		t.Fatalf("the whole script was written before the drain; make it longer")
	}
	w.checkEnvelopes(t, prefix, sc.Inbox[:len(prefix)])
	holds(t, 3*time.Second, "no inbox write after the exit", func() (bool, string) {
		n := a.inboxCount(t)
		return n == len(prefix), fmt.Sprintf("%d rows, %d at the exit", n, len(prefix))
	})
	a.startTimed(t, sc, startOptions{}, restartLimit, "a start after a drain")
	eventually(t, waitDefault, "the restarted runner's first row", func() (bool, string) {
		n := a.inboxCount(t)
		return n > len(prefix), fmt.Sprintf("%d rows", n)
	})
	next := a.envelopes(t)[len(prefix)]
	if !w.sameEnvelope(next.env, sc.Inbox[len(prefix)]) {
		t.Fatalf("the restarted runner's first row is %s; want the event after the %d acknowledged before the drain, %s",
			protojson.Format(next.env), len(prefix), protojson.Format(sc.Inbox[len(prefix)]))
	}
	a.waitRows(t, 2*time.Minute, len(sc.Inbox))
	w.checkEnvelopes(t, a.envelopes(t), sc.Inbox)
}

func testSingleWriter(t *testing.T, w *world) {
	t.Run("takeover", func(t *testing.T) {
		t.Parallel()
		a, first, sc := w.paired(t, Plan{Steps: []Step{{Messages: 5}, {Wait: 30 * time.Second}, {Messages: 5}}}, startOptions{})
		a.waitRows(t, waitDefault, sc.Marks[0])
		second := a.start(t, sc, startOptions{noHealth: true})
		holds(t, 12*time.Second, "the second instance waiting for the lease", func() (bool, string) {
			n := a.inboxCount(t)
			st, _ := second.state()
			c := a.connectsSince(t, second.started)
			return second.running() && n == sc.Marks[0] && st.GetState() != runnerv1.EngineState_ENGINE_STATE_CONNECTED && len(c) == 0,
				fmt.Sprintf("%d rows, second %s, engine.state %v since its start", n, describeStatus(st), c)
		})
		first.crash()
		killed := time.Now()
		second.waitConnected(leaseTakeover)
		t.Logf("the second instance connected %s after the SIGKILL", time.Since(killed))
		a.waitScriptOnce(t, 30*time.Second+waitDefault, sc)
	})
	t.Run("lease taken away", func(t *testing.T) {
		t.Parallel()
		a, r, sc := w.paired(t, Plan{Interval: 50 * time.Millisecond, Steps: []Step{{Messages: 1200}}}, startOptions{})
		eventually(t, waitDefault, "the script to be under way", func() (bool, string) {
			n := a.inboxCount(t)
			return n >= 10, fmt.Sprintf("%d rows", n)
		})
		ctx, cancel := context.WithTimeout(context.Background(), sqlTimeout)
		defer cancel()
		var taken time.Time
		if err := a.w.super.QueryRow(ctx, `UPDATE runner_leases SET instance = $2, renewed_at = clock_timestamp() WHERE account_id = $1 RETURNING clock_timestamp()`,
			a.ID, randomHex(t, 16)).Scan(&taken); err != nil {
			t.Fatalf("take the lease away: %v", err)
		}
		cutoff := taken.Add(leaseRenewal + leaseSlack)
		code, took, ok := r.waitExit(leaseRenewal + leaseExit)
		if !ok {
			t.Fatalf("the runner kept running %s after its lease was taken; want an exit after the next renewal, within %s", took, leaseRenewal+leaseExit)
		}
		t.Logf("exited %d, %s after the lease was taken", code, took)
		if code == 0 {
			t.Errorf("a runner that lost its lease exited 0")
		}
		rows := a.envelopes(t)
		w.checkEnvelopes(t, rows, sc.Inbox[:min(len(rows), len(sc.Inbox))])
		late := 0
		for _, row := range rows {
			if row.Received.After(cutoff) {
				late++
			}
		}
		if late > 0 {
			t.Errorf("%d rows were written after %s, the next lease renewal after the lease was taken at %s (plus %s)", late, cutoff, taken, leaseSlack)
		}
	})
}

func testAccountChecks(t *testing.T, w *world) {
	check := func(t *testing.T, a *Account, env map[string]string) {
		r := a.start(t, w.p.Script(Plan{Steps: []Step{{Messages: 1}}}), startOptions{noHealth: true, env: env})
		if code := r.mustExit(startTimeout); code == 0 {
			t.Errorf("the runner exited 0")
		}
		for _, e := range a.events(t) {
			if s := e.GetEngineState().GetState(); s == "connecting" || s == "connected" {
				t.Errorf("the runner reported %s before exiting", s)
			}
		}
		if n, s := a.inboxCount(t), a.deviceRows(t); n != 0 || s != 0 {
			t.Errorf("the runner left %d inbox and %d device_store rows", n, s)
		}
	}
	t.Run("expected number differs", func(t *testing.T) {
		t.Parallel()
		a := w.account(t, accountOptions{})
		a.addSensitive(w.p.WrongNumber)
		check(t, a, map[string]string{"CB_EXPECTED_NUMBER": w.p.WrongNumber})
	})
	t.Run("NULL wrapped_key", func(t *testing.T) {
		t.Parallel()
		check(t, w.account(t, accountOptions{nullKey: true}), nil)
	})
}

func (a *Account) waitSettled(t testing.TB, r *Runner, timeout time.Duration, what string) {
	t.Helper()
	last, stable := -1, time.Now()
	eventually(t, timeout, what, func() (bool, string) {
		n := a.inboxCount(t)
		if n != last {
			last, stable = n, time.Now()
		}
		st, err := r.state()
		return err == nil && n > 0 && st.GetPendingEvents() == 0 && time.Since(stable) > 3*time.Second, fmt.Sprintf("%d rows, %s", n, describeStatus(st))
	})
}

func testMemory(t *testing.T, w *world) {
	a := w.account(t, accountOptions{})
	r := a.start(t, Scenario{}, startOptions{})
	r.pair()
	r.waitConnected(connectTimeout)
	a.waitSettled(t, r, 2*time.Minute, "the default script to finish")
	idle := time.NewTimer(10 * time.Second)
	<-idle.C
	rss, hwm := r.memory()
	what := "VmRSS and VmHWM"
	if r.container != "" {
		what = "container usage (docker stats) and cgroup memory.peak"
	}
	t.Logf("memory after the default script and 10 s idle: %s %.1f MiB and %.1f MiB", what, float64(rss)/(1<<20), float64(hwm)/(1<<20))
	if rss >= memoryLimit || hwm >= memoryLimit {
		t.Errorf("%s are %d and %d bytes, want both below %d", what, rss, hwm, memoryLimit)
	}
}
