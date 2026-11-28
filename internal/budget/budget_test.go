package budget

import (
	"errors"
	"testing"
	"time"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func mustNew(t *testing.T, l Limits) *Budget {
	t.Helper()
	b, err := New(l)
	if err != nil {
		t.Fatalf("New(%+v): %v", l, err)
	}
	return b
}

func TestDefaults(t *testing.T) {
	b := mustNew(t, Limits{})
	if got, want := b.Limits(), (Limits{PerMinute: 20, PerDay: 300, Burst: 20}); got != want {
		t.Fatalf("limits = %+v, want %+v", got, want)
	}
	if got := mustNew(t, Limits{PerMinute: 10}).Limits().Burst; got != 10 {
		t.Fatalf("burst = %d, want PerMinute", got)
	}
}

func TestInvalidLimits(t *testing.T) {
	for _, l := range []Limits{
		{PerMinute: -1},
		{PerDay: -5},
		{PerMinute: 5, Burst: 6},
		{Burst: -1},
		{PerMinute: MaxPerMinute + 1},
		{PerDay: MaxPerDay + 1},
		{NoMinuteLimit: true, NoDayLimit: true},
		{NoMinuteLimit: true, PerMinute: 5},
		{NoMinuteLimit: true, Burst: 1},
		{NoDayLimit: true, PerDay: 3},
	} {
		if _, err := New(l); !errors.Is(err, ErrInvalidLimits) {
			t.Errorf("New(%+v) error = %v, want ErrInvalidLimits", l, err)
		}
	}
}

func TestBurstThenSteadyRate(t *testing.T) {
	b := mustNew(t, Limits{})
	for i := range 20 {
		if ok, _ := b.Reserve(epoch); !ok {
			t.Fatalf("reservation %d denied inside burst", i)
		}
	}
	ok, at := b.Reserve(epoch)
	if ok || !at.Equal(epoch.Add(3*time.Second)) {
		t.Fatalf("after burst: ok=%v retryAt=%v, want denial until +3s", ok, at)
	}
	if ok, _ := b.Reserve(at.Add(-time.Nanosecond)); ok {
		t.Fatal("reservation granted before retryAt")
	}
	if ok, _ := b.Reserve(at); !ok {
		t.Fatal("reservation denied at retryAt")
	}
	if ok, next := b.Reserve(at); ok || !next.Equal(epoch.Add(6*time.Second)) {
		t.Fatalf("second steady reservation: ok=%v retryAt=%v", ok, next)
	}
}

func TestNonIntegralInterval(t *testing.T) {
	b := mustNew(t, Limits{PerMinute: 7, Burst: 1})
	if ok, _ := b.Reserve(epoch); !ok {
		t.Fatal("first reservation denied")
	}
	_, at := b.Reserve(epoch)
	if want := epoch.Add(time.Duration(ceilDiv(int64(time.Minute), 7))); !at.Equal(want) {
		t.Fatalf("retryAt = %v, want %v", at, want)
	}
}

func TestDailyCap(t *testing.T) {
	b := mustNew(t, Limits{})
	now := epoch
	for i := range 300 {
		if ok, _ := b.Reserve(now); !ok {
			t.Fatalf("reservation %d denied", i)
		}
		now = now.Add(3 * time.Second)
	}
	now = now.Add(time.Hour)
	ok, at := b.Reserve(now)
	if ok || !at.Equal(epoch.Add(Window)) {
		t.Fatalf("over daily cap: ok=%v retryAt=%v, want %v", ok, at, epoch.Add(Window))
	}
	if ok, _ := b.Reserve(at); !ok {
		t.Fatal("denied after the oldest send left the window")
	}
}

func TestRefund(t *testing.T) {
	b := mustNew(t, Limits{PerMinute: 2, PerDay: 2})
	if b.Refund(epoch) {
		t.Fatal("refund without a reservation succeeded")
	}
	b.Reserve(epoch)
	b.Reserve(epoch)
	if ok, _ := b.Reserve(epoch); ok {
		t.Fatal("third reservation granted")
	}
	if !b.Refund(epoch) {
		t.Fatal("refund failed")
	}
	if ok, _ := b.Reserve(epoch); !ok {
		t.Fatal("refunded reservation not available")
	}
	b.Refund(epoch)
	b.Refund(epoch)
	if b.Refund(epoch) {
		t.Fatal("refund beyond reservations succeeded")
	}
	if got := b.st.tokens; got != b.capacity {
		t.Fatalf("tokens = %d after refunds, want capacity %d", got, b.capacity)
	}
}

func TestClockRegressionUsesHighWaterMark(t *testing.T) {
	b := mustNew(t, Limits{PerMinute: 1})
	b.Reserve(epoch.Add(time.Hour))
	ok, at := b.Reserve(epoch)
	if ok || !at.Equal(epoch.Add(time.Hour+time.Minute)) {
		t.Fatalf("after regression: ok=%v retryAt=%v", ok, at)
	}
}

func TestSnapshotIsCompactAndChecked(t *testing.T) {
	b := mustNew(t, Limits{})
	now := epoch
	for range 300 {
		b.Reserve(now)
		now = now.Add(3 * time.Second)
	}
	s := b.Snapshot()
	if len(s) > 2048 {
		t.Fatalf("snapshot of a full day is %d bytes", len(s))
	}
	for i := range s {
		c := append(State(nil), s...)
		c[i] ^= 0x10
		if err := mustNew(t, Limits{}).Restore(c); !errors.Is(err, ErrInvalidState) {
			t.Fatalf("flipping byte %d: error = %v", i, err)
		}
	}
	if err := mustNew(t, Limits{}).Restore(s[:len(s)-1]); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("truncated state accepted: %v", err)
	}
	if err := mustNew(t, Limits{}).Restore(nil); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("empty state accepted: %v", err)
	}
}

func TestRestoreRejectsUnknownVersion(t *testing.T) {
	s := mustNew(t, Limits{}).Snapshot()
	body := append([]byte{2}, s[1:len(s)-4]...)
	if err := mustNew(t, Limits{}).Restore(withChecksum(body)); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("version 2 accepted: %v", err)
	}
}

func TestFailedRestoreKeepsState(t *testing.T) {
	b := mustNew(t, Limits{PerMinute: 1})
	b.Reserve(epoch)
	before := b.Snapshot()
	if err := b.Restore(State("garbage!")); err == nil {
		t.Fatal("garbage accepted")
	}
	if string(b.Snapshot()) != string(before) {
		t.Fatal("failed restore changed the state")
	}
}

func TestRestoreClampsToCurrentLimits(t *testing.T) {
	big := mustNew(t, Limits{PerMinute: 60, PerDay: 100})
	for range 10 {
		big.Reserve(epoch)
	}
	small := mustNew(t, Limits{PerMinute: 5, PerDay: 8})
	if err := small.Restore(big.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if small.st.tokens > small.capacity || len(small.st.sends) > 8 {
		t.Fatalf("restored state exceeds limits: tokens=%d sends=%d", small.st.tokens, len(small.st.sends))
	}
	if ok, at := small.Reserve(epoch); ok || !at.Equal(epoch.Add(Window)) {
		t.Fatalf("restored budget granted beyond the daily cap: ok=%v retryAt=%v", ok, at)
	}
}

func TestRestoreFreshState(t *testing.T) {
	b := mustNew(t, Limits{PerMinute: 3})
	if err := b.Restore(mustNew(t, Limits{PerMinute: 30}).Snapshot()); err != nil {
		t.Fatal(err)
	}
	granted := 0
	for {
		ok, _ := b.Reserve(epoch)
		if !ok {
			break
		}
		granted++
	}
	if granted != 3 {
		t.Fatalf("granted %d at one instant, want burst 3", granted)
	}
}

func TestDenialAtUnixEpochIsNotAGrant(t *testing.T) {
	b := mustNew(t, Limits{PerMinute: 1, Burst: 1, PerDay: 300})
	if ok, _ := b.Reserve(time.Unix(0, -int64(time.Minute))); !ok {
		t.Fatal("first reservation denied")
	}
	ok, retryAt := b.Reserve(time.Unix(0, -1))
	if ok {
		t.Fatal("second reservation inside one minute granted")
	}
	if want := time.Unix(0, 0).UTC(); !retryAt.Equal(want) {
		t.Fatalf("retryAt %v, want %v", retryAt, want)
	}
	if ok, _ := b.Reserve(time.Unix(0, 0)); !ok {
		t.Fatal("reservation at retryAt denied")
	}
}

func TestDailyDenialAtUnixEpochIsNotAGrant(t *testing.T) {
	b := mustNew(t, Limits{PerMinute: 1, Burst: 1, PerDay: 1})
	start := time.Unix(0, -int64(Window))
	if ok, _ := b.Reserve(start); !ok {
		t.Fatal("first reservation denied")
	}
	ok, retryAt := b.Reserve(time.Unix(0, -1))
	if ok {
		t.Fatal("second reservation inside 24 h granted")
	}
	if want := time.Unix(0, 0).UTC(); !retryAt.Equal(want) {
		t.Fatalf("retryAt %v, want %v", retryAt, want)
	}
}

func TestMinuteLimitOff(t *testing.T) {
	b := mustNew(t, Limits{NoMinuteLimit: true, PerDay: 50})
	if got, want := b.Limits(), (Limits{NoMinuteLimit: true, PerDay: 50}); got != want {
		t.Fatalf("limits = %+v, want %+v", got, want)
	}
	for i := range 50 {
		if ok, _ := b.Reserve(epoch); !ok {
			t.Fatalf("reservation %d denied without a minute limit", i)
		}
	}
	if ok, at := b.Reserve(epoch); ok || !at.Equal(epoch.Add(Window)) {
		t.Fatalf("over the day limit: ok=%v retryAt=%v", ok, at)
	}
	if !b.Refund(epoch) {
		t.Fatal("refund failed")
	}
	if ok, _ := b.Reserve(epoch); !ok {
		t.Fatal("refunded reservation not available")
	}
}

func TestDayLimitOff(t *testing.T) {
	b := mustNew(t, Limits{PerMinute: 60, NoDayLimit: true})
	if got, want := b.Limits(), (Limits{PerMinute: 60, Burst: 60, NoDayLimit: true}); got != want {
		t.Fatalf("limits = %+v, want %+v", got, want)
	}
	if b.Refund(epoch) {
		t.Fatal("refund without a reservation succeeded")
	}
	now := epoch
	for i := range MaxPerDay + 10 {
		if ok, _ := b.Reserve(now); !ok {
			t.Fatalf("reservation %d denied at the steady rate without a day limit", i)
		}
		now = now.Add(time.Second)
	}
	if len(b.st.sends) != 0 {
		t.Fatalf("%d sends kept without a day limit", len(b.st.sends))
	}
	if len(b.Snapshot()) > 64 {
		t.Fatalf("snapshot without a day limit is %d bytes", len(b.Snapshot()))
	}
	for range 60 {
		b.Reserve(now)
	}
	if ok, at := b.Reserve(now); ok || !at.Equal(now.Add(time.Second)) {
		t.Fatalf("over the minute limit: ok=%v retryAt=%v", ok, at)
	}
	if !b.Refund(now) {
		t.Fatal("refund failed")
	}
	if ok, _ := b.Reserve(now); !ok {
		t.Fatal("refunded reservation not available")
	}
}

func TestRestoreAcrossLimitsTurnedOff(t *testing.T) {
	dayOn := mustNew(t, Limits{PerMinute: 10, PerDay: 10})
	for range 10 {
		dayOn.Reserve(epoch)
	}
	dayOff := mustNew(t, Limits{PerMinute: 10, NoDayLimit: true})
	if err := dayOff.Restore(dayOn.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if len(dayOff.st.sends) != 0 || dayOff.st.tokens != 0 {
		t.Fatalf("restored without a day limit: tokens=%d sends=%d", dayOff.st.tokens, len(dayOff.st.sends))
	}
	minuteOff := mustNew(t, Limits{NoMinuteLimit: true, PerDay: 10})
	minuteOff.Reserve(epoch)
	again := mustNew(t, Limits{NoMinuteLimit: true, PerDay: 10})
	if err := again.Restore(minuteOff.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if string(again.Snapshot()) != string(minuteOff.Snapshot()) {
		t.Fatal("snapshot without a minute limit is not stable")
	}
	minuteOn := mustNew(t, Limits{PerMinute: 3, PerDay: 10})
	if err := minuteOn.Restore(minuteOff.Snapshot()); err != nil {
		t.Fatal(err)
	}
	granted := 0
	for {
		if ok, _ := minuteOn.Reserve(epoch); !ok {
			break
		}
		granted++
	}
	if granted != 3 {
		t.Fatalf("granted %d after restoring a state without a minute limit, want burst 3", granted)
	}
}
