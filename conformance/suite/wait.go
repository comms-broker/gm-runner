// SPDX-License-Identifier: Apache-2.0

package suite

import (
	"bufio"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	eventsv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/events/v1"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const (
	pollEvery   = 50 * time.Millisecond
	waitDefault = 30 * time.Second
	eventSource = "commsbroker.runner"
)

func eventually(t testing.TB, timeout time.Duration, what string, check func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ok, last := check()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("waited %s for %s; last seen: %s", timeout, what, last)
		}
		time.Sleep(pollEvery)
	}
}

func holds(t testing.TB, d time.Duration, what string, check func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if ok, last := check(); !ok {
			t.Fatalf("%s stopped holding: %s", what, last)
		}
		time.Sleep(pollEvery)
	}
}

type event struct {
	*eventsv1.Event
	DetailType string
	Bus        string
	Source     string
}

func (a *Account) events(t testing.TB) []event {
	t.Helper()
	var out []event
	for _, e := range a.w.aws.Entries() {
		ev := &eventsv1.Event{}
		if err := protojson.Unmarshal([]byte(e.Detail), ev); err != nil {
			if strings.Contains(e.Detail, a.ID) {
				t.Errorf("event of account %s does not decode as commsbroker.events.v1.Event: %v: %s", a.ID, err, e.Detail)
			}
			continue
		}
		if ev.GetAccountId() != a.ID {
			continue
		}
		out = append(out, event{Event: ev, DetailType: e.DetailType, Bus: e.EventBusName, Source: e.Source})
	}
	return out
}

func describeEvents(evs []event) string {
	var b strings.Builder
	for _, e := range evs {
		fmt.Fprintf(&b, "\n  %s %s", e.DetailType, protojson.Format(e.Event))
	}
	return b.String()
}

func stateName(s runnerv1.EngineState) string {
	return strings.ToLower(strings.TrimPrefix(s.String(), "ENGINE_STATE_"))
}

func reasonName(r runnerv1.DisconnectReason) string {
	if r == runnerv1.DisconnectReason_DISCONNECT_REASON_UNSPECIFIED {
		return ""
	}
	return strings.ToLower(strings.TrimPrefix(r.String(), "DISCONNECT_REASON_"))
}

func describeStatus(s *runnerv1.EngineStatus) string {
	if s == nil {
		return "<nil>"
	}
	return protojson.Format(s)
}

func (r *Runner) waitState(timeout time.Duration, state runnerv1.EngineState, reason runnerv1.DisconnectReason) *runnerv1.EngineStatus {
	r.t.Helper()
	var last *runnerv1.EngineStatus
	eventually(r.t, timeout, fmt.Sprintf("runner %s to report %s %s", r.name, stateName(state), reasonName(reason)), func() (bool, string) {
		if !r.running() {
			r.t.Fatalf("runner %s exited with %d while waiting for state %s", r.name, r.exitCode, stateName(state))
		}
		s, err := r.state()
		if err != nil {
			return false, err.Error()
		}
		last = s
		return s.GetState() == state && s.GetReason() == reason, describeStatus(s)
	})
	return last
}

func (r *Runner) waitConnected(timeout time.Duration) *runnerv1.EngineStatus {
	r.t.Helper()
	return r.waitState(timeout, runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
}

func (a *Account) waitRows(t testing.TB, timeout time.Duration, n int) {
	t.Helper()
	eventually(t, timeout, fmt.Sprintf("%d inbox rows of account %s", n, a.ID), func() (bool, string) {
		got := a.inboxCount(t)
		if got > n {
			t.Fatalf("account %s has %d inbox rows, more than the %d expected", a.ID, got, n)
		}
		return got == n, strconv.Itoa(got) + " rows"
	})
}

func (a *Account) waitEvent(t testing.TB, timeout time.Duration, what string, match func(event) bool) event {
	t.Helper()
	var found event
	eventually(t, timeout, what, func() (bool, string) {
		evs := a.events(t)
		for _, e := range evs {
			if match(e) {
				found = e
				return true, ""
			}
		}
		return false, describeEvents(evs)
	})
	return found
}

func isState(state string, reason string) func(event) bool {
	return func(e event) bool {
		return e.DetailType == "engine.state" && e.GetEngineState().GetState() == state && e.GetEngineState().GetReason() == reason
	}
}

func (r *Runner) metrics() map[string]float64 {
	r.t.Helper()
	code, body, err := r.get("/metrics")
	if err != nil || code != 200 {
		r.t.Fatalf("GET /metrics = %d, %v", code, err)
	}
	out := map[string]float64{}
	sc := bufio.NewScanner(strings.NewReader(body))
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		if i < 0 {
			continue
		}
		v, err := strconv.ParseFloat(line[i+1:], 64)
		if err != nil {
			continue
		}
		out[line[:i]] = v
	}
	return out
}
