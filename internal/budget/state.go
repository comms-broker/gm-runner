package budget

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

type State []byte

const maxStateInt = max(MaxPerMinute, MaxPerDay)

const (
	stateVersion = 1
	flagHasLast  = 1
	maxLast      = int64(1) << 62
)

var ErrInvalidState = errors.New("budget: invalid state")

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func (b *Budget) Snapshot() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.st
	buf := make([]byte, 0, 32+len(st.sends)*5)
	buf = append(buf, stateVersion)
	buf = binary.AppendVarint(buf, int64(b.limits.PerMinute))
	buf = binary.AppendVarint(buf, int64(b.limits.PerDay))
	buf = binary.AppendVarint(buf, int64(b.limits.Burst))
	var flags byte
	if st.hasLast {
		flags |= flagHasLast
	}
	buf = append(buf, flags)
	buf = binary.AppendVarint(buf, st.last)
	buf = binary.AppendVarint(buf, st.tokens)
	buf = binary.AppendVarint(buf, int64(len(st.sends)))
	prev := st.last
	for i, s := range st.sends {
		if i == 0 {
			buf = binary.AppendVarint(buf, st.last-s)
		} else {
			buf = binary.AppendVarint(buf, s-prev)
		}
		prev = s
	}
	return binary.BigEndian.AppendUint32(buf, crc32.Checksum(buf, castagnoli))
}

func (b *Budget) Restore(s State) error {
	st, err := decode(s)
	if err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	st.tokens = min(st.tokens, b.capacity)
	if extra := len(st.sends) - b.limits.PerDay; extra > 0 {
		st.sends = st.sends[extra:]
	}
	b.st = st
	b.prune()
	return nil
}

func decode(s State) (state, error) {
	if len(s) < 5 {
		return state{}, fmt.Errorf("%w: %d bytes", ErrInvalidState, len(s))
	}
	body, sum := s[:len(s)-4], binary.BigEndian.Uint32(s[len(s)-4:])
	if crc32.Checksum(body, castagnoli) != sum {
		return state{}, fmt.Errorf("%w: checksum mismatch", ErrInvalidState)
	}
	if body[0] != stateVersion {
		return state{}, fmt.Errorf("%w: unsupported version %d", ErrInvalidState, body[0])
	}
	r := reader{buf: body[1:]}
	var l Limits
	l.PerMinute = r.int(1)
	l.PerDay = r.int(1)
	l.Burst = r.int(1)
	flags := r.byte()
	last := r.varint(-maxLast, maxLast)
	tokens := r.varint(0, MaxPerMinute*unit)
	count := r.int(0)
	if r.err != nil {
		return state{}, r.err
	}
	if err := l.check(); err != nil {
		return state{}, fmt.Errorf("%w: %w", ErrInvalidState, err)
	}
	if flags&^flagHasLast != 0 {
		return state{}, fmt.Errorf("%w: unknown flags %#x", ErrInvalidState, flags)
	}
	capacity := int64(l.Burst) * unit
	st := state{hasLast: flags&flagHasLast != 0, last: last, tokens: tokens}
	switch {
	case tokens > capacity:
		return state{}, fmt.Errorf("%w: tokens exceed burst", ErrInvalidState)
	case count > l.PerDay:
		return state{}, fmt.Errorf("%w: %d sends exceed PerDay", ErrInvalidState, count)
	case !st.hasLast && (last != 0 || tokens != capacity || count != 0):
		return state{}, fmt.Errorf("%w: unused budget carries usage", ErrInvalidState)
	}
	if count > 0 {
		st.sends = make([]int64, 0, count)
		cur := last - r.varint(0, day-1)
		st.sends = append(st.sends, cur)
		for range count - 1 {
			cur += r.varint(0, last-cur)
			st.sends = append(st.sends, cur)
		}
	}
	if r.err != nil {
		return state{}, r.err
	}
	if len(r.buf) != 0 {
		return state{}, fmt.Errorf("%w: %d trailing bytes", ErrInvalidState, len(r.buf))
	}
	return st, nil
}

type reader struct {
	buf []byte
	err error
}

func (r *reader) varint(lo, hi int64) int64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Varint(r.buf)
	if n <= 0 {
		r.err = fmt.Errorf("%w: truncated or overlong varint", ErrInvalidState)
		return 0
	}
	if v < lo || v > hi {
		r.err = fmt.Errorf("%w: value %d outside %d..%d", ErrInvalidState, v, lo, hi)
		return 0
	}
	r.buf = r.buf[n:]
	return v
}

func (r *reader) int(lo int) int {
	return int(r.varint(int64(lo), int64(maxStateInt)))
}

func (r *reader) byte() byte {
	if r.err != nil {
		return 0
	}
	if len(r.buf) == 0 {
		r.err = fmt.Errorf("%w: truncated", ErrInvalidState)
		return 0
	}
	b := r.buf[0]
	r.buf = r.buf[1:]
	return b
}
