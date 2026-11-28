// Package budget is the outbound send budget: a per-minute token bucket combined with a rolling 24-hour cap.
package budget

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	DefaultPerMinute = 20
	DefaultPerDay    = 300
	MaxPerMinute     = 100_000
	MaxPerDay        = 100_000
	Window           = 24 * time.Hour
)

const unit = int64(time.Minute)

const day = int64(Window)

var ErrInvalidLimits = errors.New("budget: invalid limits")

// Limits allows at most Burst+floor((W-1ns)*PerMinute/1m) reservations per half-open window W and PerDay per 24 h; zero fields take defaults, a No*Limit flag turns that limit off.
type Limits struct {
	PerMinute     int
	PerDay        int
	Burst         int
	NoMinuteLimit bool
	NoDayLimit    bool
}

func (l Limits) normalize() (Limits, error) {
	if !l.NoMinuteLimit {
		if l.PerMinute == 0 {
			l.PerMinute = DefaultPerMinute
		}
		if l.Burst == 0 {
			l.Burst = l.PerMinute
		}
	}
	if !l.NoDayLimit && l.PerDay == 0 {
		l.PerDay = DefaultPerDay
	}
	if err := l.check(); err != nil {
		return Limits{}, err
	}
	return l, nil
}

func (l Limits) check() error {
	switch {
	case l.NoMinuteLimit && l.NoDayLimit:
		return fmt.Errorf("%w: both limits are off", ErrInvalidLimits)
	case l.NoMinuteLimit && (l.PerMinute != 0 || l.Burst != 0):
		return fmt.Errorf("%w: PerMinute and Burst must be 0 without a minute limit", ErrInvalidLimits)
	case l.NoDayLimit && l.PerDay != 0:
		return fmt.Errorf("%w: PerDay must be 0 without a day limit", ErrInvalidLimits)
	case !l.NoMinuteLimit && (l.PerMinute < 1 || l.PerMinute > MaxPerMinute):
		return fmt.Errorf("%w: PerMinute %d outside 1..%d", ErrInvalidLimits, l.PerMinute, MaxPerMinute)
	case !l.NoDayLimit && (l.PerDay < 1 || l.PerDay > MaxPerDay):
		return fmt.Errorf("%w: PerDay %d outside 1..%d", ErrInvalidLimits, l.PerDay, MaxPerDay)
	case !l.NoMinuteLimit && (l.Burst < 1 || l.Burst > l.PerMinute):
		return fmt.Errorf("%w: Burst %d outside 1..PerMinute", ErrInvalidLimits, l.Burst)
	}
	return nil
}

type Budget struct {
	mu       sync.Mutex
	limits   Limits
	capacity int64
	st       state
}

type state struct {
	hasLast bool
	last    int64
	tokens  int64
	sends   []int64
}

func New(l Limits) (*Budget, error) {
	l, err := l.normalize()
	if err != nil {
		return nil, err
	}
	capacity := int64(l.Burst) * unit
	return &Budget{limits: l, capacity: capacity, st: state{tokens: capacity}}, nil
}

func (b *Budget) Limits() Limits { return b.limits }

func (b *Budget) Reserve(now time.Time) (ok bool, retryAt time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	eff := b.advance(now.UnixNano())
	at, denied := eff, false
	if !b.limits.NoMinuteLimit && b.st.tokens < unit {
		at, denied = eff+ceilDiv(unit-b.st.tokens, int64(b.limits.PerMinute)), true
	}
	if !b.limits.NoDayLimit && len(b.st.sends) >= b.limits.PerDay {
		at, denied = max(at, b.st.sends[len(b.st.sends)-b.limits.PerDay]+day), true
	}
	if denied {
		return false, time.Unix(0, at).UTC()
	}
	if !b.limits.NoMinuteLimit {
		b.st.tokens -= unit
	}
	if !b.limits.NoDayLimit {
		b.st.sends = append(b.st.sends, eff)
	}
	return true, time.Time{}
}

func (b *Budget) Refund(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.advance(now.UnixNano())
	switch {
	case b.limits.NoDayLimit:
		if b.st.tokens >= b.capacity {
			return false
		}
	case len(b.st.sends) == 0:
		return false
	default:
		b.st.sends = b.st.sends[:len(b.st.sends)-1]
	}
	b.st.tokens = min(b.capacity, b.st.tokens+unit)
	return true
}

func (b *Budget) advance(now int64) int64 {
	switch {
	case !b.st.hasLast:
		b.st.hasLast, b.st.last = true, now
	case now > b.st.last:
		b.refill(now - b.st.last)
		b.st.last = now
	}
	b.prune()
	return b.st.last
}

func (b *Budget) refill(elapsed int64) {
	missing := b.capacity - b.st.tokens
	if missing <= 0 {
		return
	}
	rate := int64(b.limits.PerMinute)
	if elapsed >= ceilDiv(missing, rate) {
		b.st.tokens = b.capacity
		return
	}
	b.st.tokens += elapsed * rate
}

func (b *Budget) prune() {
	k := 0
	for k < len(b.st.sends) && b.st.sends[k]+day <= b.st.last {
		k++
	}
	if k > 0 {
		n := copy(b.st.sends, b.st.sends[k:])
		b.st.sends = b.st.sends[:n]
	}
}

func ceilDiv(a, b int64) int64 {
	return (a + b - 1) / b
}
