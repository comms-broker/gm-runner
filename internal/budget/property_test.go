package budget

import (
	"encoding/binary"
	"hash/crc32"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"
)

const minute = int64(time.Minute)

func withChecksum(body []byte) State {
	return binary.BigEndian.AppendUint32(append([]byte(nil), body...), crc32.Checksum(body, castagnoli))
}

func clone(b *Budget) *Budget {
	c := &Budget{limits: b.limits, capacity: b.capacity, st: b.st}
	c.st.sends = slices.Clone(b.st.sends)
	return c
}

func drawLimits(t *rapid.T, prefix string) Limits {
	pm := rapid.IntRange(1, 30).Draw(t, prefix+"perMinute")
	return Limits{
		PerMinute: pm,
		Burst:     rapid.IntRange(1, pm).Draw(t, prefix+"burst"),
		PerDay:    rapid.IntRange(1, 60).Draw(t, prefix+"perDay"),
	}
}

func drawAnyLimits(t *rapid.T, prefix string) Limits {
	l := drawLimits(t, prefix)
	switch rapid.IntRange(0, 3).Draw(t, prefix+"off") {
	case 1:
		l.PerMinute, l.Burst, l.NoMinuteLimit = 0, 0, true
	case 2:
		l.PerDay, l.NoDayLimit = 0, true
	}
	return l
}

func drawStep(t *rapid.T) int64 {
	switch rapid.IntRange(0, 9).Draw(t, "stepKind") {
	case 0:
		return -rapid.Int64Range(0, int64(time.Hour)).Draw(t, "back")
	case 1:
		return rapid.Int64Range(0, int64(30*time.Hour)).Draw(t, "hours")
	case 2, 3:
		return rapid.Int64Range(0, int64(10*time.Minute)).Draw(t, "minutes")
	case 4:
		return rapid.Int64Range(0, 3).Draw(t, "nanos")
	default:
		return rapid.Int64Range(0, int64(5*time.Second)).Draw(t, "seconds")
	}
}

type action struct {
	refund bool
	at     int64
}

type runner struct {
	b         *Budget
	clock     int64
	lastRetry int64
	hasRetry  bool
	granted   []int64
}

func drawOrigin(t *rapid.T) int64 {
	if rapid.Bool().Draw(t, "nearUnixZero") {
		return rapid.Int64Range(-2*day, 2*day).Draw(t, "origin")
	}
	return epoch.UnixNano()
}

func newRunner(t *rapid.T, l Limits) *runner {
	b, err := New(l)
	if err != nil {
		t.Fatalf("New(%+v): %v", l, err)
	}
	return &runner{b: b, clock: drawOrigin(t)}
}

func (r *runner) draw(t *rapid.T) action {
	switch rapid.IntRange(0, 9).Draw(t, "op") {
	case 0:
		return action{refund: true, at: r.clock}
	case 1, 2:
		if r.hasRetry {
			r.clock = r.lastRetry
		}
	default:
		r.clock += drawStep(t)
	}
	return action{at: r.clock}
}

func (r *runner) apply(a action) (bool, int64) {
	eff := max(a.at, r.b.st.last)
	if !r.b.st.hasLast {
		eff = a.at
	}
	if a.refund {
		if r.b.Refund(time.Unix(0, a.at)) {
			r.granted = r.granted[:len(r.granted)-1]
		}
		return false, 0
	}
	ok, at := r.b.Reserve(time.Unix(0, a.at))
	if ok {
		r.granted = append(r.granted, eff)
		return true, 0
	}
	r.lastRetry, r.hasRetry = at.UnixNano(), true
	return false, r.lastRetry
}

func maxInWindow(granted []int64, w int64) int {
	best, j := 0, 0
	for i := range granted {
		for j < len(granted) && granted[j] < granted[i]+w {
			j++
		}
		best = max(best, j-i)
	}
	return best
}

func windowBound(l Limits, w int64) int {
	return l.Burst + int((w-1)*int64(l.PerMinute)/minute)
}

func checkInvariants(t *rapid.T, b *Budget) {
	if b.st.tokens < 0 || b.st.tokens > b.capacity {
		t.Fatalf("tokens %d outside 0..%d", b.st.tokens, b.capacity)
	}
	if len(b.st.sends) > b.limits.PerDay || !slices.IsSorted(b.st.sends) {
		t.Fatalf("sends %v violate PerDay %d or order", b.st.sends, b.limits.PerDay)
	}
	if b.limits.NoMinuteLimit && (b.capacity != 0 || b.st.tokens != 0) {
		t.Fatalf("tokens %d of capacity %d kept without a minute limit", b.st.tokens, b.capacity)
	}
}

func instantBound(l Limits) int {
	switch {
	case l.NoMinuteLimit:
		return l.PerDay
	case l.NoDayLimit:
		return l.Burst
	}
	return min(l.Burst, l.PerDay)
}

func TestPropertyWindowBounds(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		l := drawAnyLimits(t, "")
		w := rapid.Int64Range(1, 5*minute).Draw(t, "window")
		r := newRunner(t, l)
		for range rapid.IntRange(1, 400).Draw(t, "steps") {
			r.apply(r.draw(t))
			checkInvariants(t, r.b)
		}
		if !slices.IsSorted(r.granted) {
			t.Fatalf("grant instants went backwards: %v", r.granted)
		}
		if !l.NoMinuteLimit {
			if got, bound := maxInWindow(r.granted, minute), windowBound(l, minute); got > bound {
				t.Fatalf("%d grants in a 60s window, bound %d", got, bound)
			}
			if got, bound := maxInWindow(r.granted, w), windowBound(l, w); got > bound {
				t.Fatalf("%d grants in a %v window, bound %d", got, time.Duration(w), bound)
			}
		}
		if got := maxInWindow(r.granted, day); !l.NoDayLimit && got > l.PerDay {
			t.Fatalf("%d grants in 24h, PerDay %d", got, l.PerDay)
		}
	})
}

func TestPropertyWindowBoundIsTight(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		l := drawLimits(t, "")
		l.PerDay = MaxPerDay
		r := newRunner(t, l)
		for range 4 * l.PerMinute {
			ok, at := r.apply(action{at: r.clock})
			if !ok {
				r.clock = at
				r.apply(action{at: r.clock})
			}
		}
		if got, bound := maxInWindow(r.granted, minute), windowBound(l, minute); got != bound {
			t.Fatalf("greedy client got %d grants per 60s, bound %d", got, bound)
		}
	})
}

func TestPropertyRetryAtIsEarliest(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		r := newRunner(t, drawAnyLimits(t, ""))
		for range rapid.IntRange(1, 300).Draw(t, "steps") {
			a := r.draw(t)
			before := clone(r.b)
			ok, at := r.apply(a)
			if a.refund || ok {
				continue
			}
			if at <= max(a.at, before.st.last) {
				t.Fatalf("retryAt %d not after the denial instant %d", at, a.at)
			}
			if ok, _ := clone(before).Reserve(time.Unix(0, at)); !ok {
				t.Fatalf("Reserve at retryAt %d denied", at)
			}
			if ok, _ := clone(before).Reserve(time.Unix(0, at-1)); ok {
				t.Fatalf("Reserve 1ns before retryAt %d granted", at)
			}
		}
	})
}

func TestPropertySnapshotRoundTrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		l := drawAnyLimits(t, "")
		r := newRunner(t, l)
		for range rapid.IntRange(0, 200).Draw(t, "prefix") {
			r.apply(r.draw(t))
		}
		restored, err := New(l)
		if err != nil {
			t.Fatal(err)
		}
		if err := restored.Restore(r.b.Snapshot()); err != nil {
			t.Fatalf("Restore(Snapshot()): %v", err)
		}
		if string(restored.Snapshot()) != string(r.b.Snapshot()) {
			t.Fatal("snapshot is not stable across a round trip")
		}
		twin := &runner{b: restored, clock: r.clock, lastRetry: r.lastRetry, hasRetry: r.hasRetry, granted: slices.Clone(r.granted)}
		for range rapid.IntRange(1, 200).Draw(t, "suffix") {
			a := r.draw(t)
			ok1, at1 := r.apply(a)
			ok2, at2 := twin.apply(a)
			if ok1 != ok2 || at1 != at2 {
				t.Fatalf("decisions diverged after restore: original (%v,%d) restored (%v,%d)", ok1, at1, ok2, at2)
			}
		}
	})
}

func TestPropertyRestoreNeverExceedsFresh(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		src := newRunner(t, drawAnyLimits(t, "src"))
		for range rapid.IntRange(0, 200).Draw(t, "prefix") {
			src.apply(src.draw(t))
		}
		l := drawAnyLimits(t, "dst")
		restored, err := New(l)
		if err != nil {
			t.Fatal(err)
		}
		if err := restored.Restore(src.b.Snapshot()); err != nil {
			t.Fatalf("Restore: %v", err)
		}
		checkInvariants(t, restored)
		fresh, _ := New(l)
		clock := src.clock + rapid.Int64Range(-int64(time.Hour), int64(time.Hour)).Draw(t, "restart")
		var nRestored, nFresh int
		for range rapid.IntRange(1, 300).Draw(t, "after") {
			clock += max(0, drawStep(t))
			if ok, _ := restored.Reserve(time.Unix(0, clock)); ok {
				nRestored++
			}
			if ok, _ := fresh.Reserve(time.Unix(0, clock)); ok {
				nFresh++
			}
			if nRestored > nFresh {
				t.Fatalf("restored budget granted %d, fresh budget %d", nRestored, nFresh)
			}
		}
	})
}

func TestPropertyRefundNeverExceedsLimits(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		l := drawAnyLimits(t, "")
		r := newRunner(t, l)
		for range rapid.IntRange(0, 200).Draw(t, "steps") {
			r.apply(r.draw(t))
		}
		for range rapid.IntRange(0, 3*max(l.PerMinute, l.PerDay)).Draw(t, "refunds") {
			r.b.Refund(time.Unix(0, r.clock))
			checkInvariants(t, r.b)
		}
		granted := 0
		for {
			if ok, _ := r.b.Reserve(time.Unix(0, r.clock)); !ok {
				break
			}
			granted++
		}
		if granted > instantBound(l) {
			t.Fatalf("granted %d at one instant after refunds, limit %d", granted, instantBound(l))
		}
	})
}

func TestPropertyClockRegressionIsMonotonic(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		r := newRunner(t, drawAnyLimits(t, ""))
		for range rapid.IntRange(1, 200).Draw(t, "steps") {
			r.apply(r.draw(t))
		}
		if !r.b.st.hasLast {
			return
		}
		hw := r.b.st.last
		earlier := hw - rapid.Int64Range(1, 48*int64(time.Hour)).Draw(t, "regression")
		later := hw + rapid.Int64Range(0, 48*int64(time.Hour)).Draw(t, "progress")
		okHW, atHW := clone(r.b).Reserve(time.Unix(0, hw))
		okEarly, atEarly := clone(r.b).Reserve(time.Unix(0, earlier))
		if okHW != okEarly || !atHW.Equal(atEarly) {
			t.Fatalf("regressed clock decided (%v,%v), high-water mark (%v,%v)", okEarly, atEarly, okHW, atHW)
		}
		if okLater, _ := clone(r.b).Reserve(time.Unix(0, later)); okHW && !okLater {
			t.Fatal("a later instant was denied although an earlier one was granted")
		}
	})
}

func FuzzRestore(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("not a budget state"))
	b, _ := New(Limits{PerMinute: 3, PerDay: 5})
	f.Add([]byte(b.Snapshot()))
	for i := range 7 {
		b.Reserve(epoch.Add(time.Duration(i) * 7 * time.Second))
		f.Add([]byte(b.Snapshot()))
	}
	b.Refund(epoch.Add(time.Minute))
	f.Add([]byte(b.Snapshot()))
	f.Fuzz(func(t *testing.T, data []byte) {
		for _, s := range []State{State(data), withChecksum(data)} {
			b, err := New(Limits{PerMinute: 4, PerDay: 6, Burst: 2})
			if err != nil {
				t.Fatal(err)
			}
			before := string(b.Snapshot())
			if err := b.Restore(s); err != nil {
				if string(b.Snapshot()) != before {
					t.Fatal("failed restore changed the state")
				}
				continue
			}
			if b.st.tokens < 0 || b.st.tokens > b.capacity || len(b.st.sends) > b.limits.PerDay || !slices.IsSorted(b.st.sends) {
				t.Fatalf("restored state violates limits: %+v", b.st)
			}
			for _, s := range b.st.sends {
				if s > b.st.last || s+day <= b.st.last {
					t.Fatalf("restored send %d outside the window ending %d", s, b.st.last)
				}
			}
			again, _ := New(b.limits)
			if err := again.Restore(b.Snapshot()); err != nil {
				t.Fatalf("re-restoring a snapshot failed: %v", err)
			}
			if string(again.Snapshot()) != string(b.Snapshot()) {
				t.Fatal("snapshot not stable")
			}
			now := time.Unix(0, b.st.last)
			granted := 0
			for {
				if ok, _ := b.Reserve(now); !ok {
					break
				}
				granted++
			}
			if granted > min(b.limits.Burst, b.limits.PerDay) {
				t.Fatalf("restored budget granted %d at one instant", granted)
			}
		}
	})
}
