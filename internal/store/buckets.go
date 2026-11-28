package store

import (
	"context"
	"errors"
)

const (
	BucketSession     = "session"
	BucketRunnerState = "runner_state"
	BucketDirectChats = "direct_chats"

	MaxStateValueSize = 16 << 10
	MaxIDSize         = 256
)

var (
	ErrEmptySession = errors.New("store: empty session blob")
	ErrInvalidName  = errors.New("store: invalid state name")
	ErrInvalidID    = errors.New("store: invalid participant or conversation id")

	sessionName = []byte("libgm")
)

type Session struct{ kv *KV }

func (k *KV) Session() *Session { return &Session{kv: k} }

func (s *Session) Load(ctx context.Context) ([]byte, bool, error) {
	return s.kv.Get(ctx, BucketSession, sessionName)
}

func (s *Session) Save(ctx context.Context, blob []byte) error {
	if len(blob) == 0 {
		return ErrEmptySession
	}
	return s.kv.Put(ctx, BucketSession, sessionName, blob)
}

func (s *Session) Wipe(ctx context.Context) error {
	return s.kv.Delete(ctx, BucketSession, sessionName)
}

type State struct{ kv *KV }

func (k *KV) State() *State { return &State{kv: k} }

func checkStateName(name string) error {
	if name == "" || len(name) > MaxNameSize {
		return ErrInvalidName
	}
	return nil
}

func (s *State) Get(ctx context.Context, name string) ([]byte, bool, error) {
	if err := checkStateName(name); err != nil {
		return nil, false, err
	}
	return s.kv.Get(ctx, BucketRunnerState, []byte(name))
}

func (s *State) Put(ctx context.Context, name string, value []byte) error {
	if err := checkStateName(name); err != nil {
		return err
	}
	if len(value) > MaxStateValueSize {
		return ErrValueTooLarge
	}
	return s.kv.Put(ctx, BucketRunnerState, []byte(name), value)
}

func (s *State) Delete(ctx context.Context, name string) error {
	if err := checkStateName(name); err != nil {
		return err
	}
	return s.kv.Delete(ctx, BucketRunnerState, []byte(name))
}

func (s *State) Update(ctx context.Context, name string, fn func(old []byte, ok bool) ([]byte, error)) error {
	if err := checkStateName(name); err != nil {
		return err
	}
	return s.kv.Update(ctx, BucketRunnerState, []byte(name), func(old []byte, ok bool) ([]byte, error) {
		next, err := fn(old, ok)
		if err == nil && len(next) > MaxStateValueSize {
			return nil, ErrValueTooLarge
		}
		return next, err
	})
}

type DirectChats struct{ kv *KV }

func (k *KV) DirectChats() *DirectChats { return &DirectChats{kv: k} }

func checkID(id string) error {
	if id == "" || len(id) > MaxIDSize {
		return ErrInvalidID
	}
	return nil
}

func (d *DirectChats) Get(ctx context.Context, participantID string) (string, bool, error) {
	if err := checkID(participantID); err != nil {
		return "", false, err
	}
	v, ok, err := d.kv.Get(ctx, BucketDirectChats, []byte(participantID))
	return string(v), ok, err
}

func (d *DirectChats) Swap(ctx context.Context, participantID, conversationID string) (previous string, changed bool, err error) {
	if err := checkID(participantID); err != nil {
		return "", false, err
	}
	if err := checkID(conversationID); err != nil {
		return "", false, err
	}
	var had bool
	err = d.kv.Update(ctx, BucketDirectChats, []byte(participantID), func(old []byte, ok bool) ([]byte, error) {
		previous, had = string(old), ok
		return []byte(conversationID), nil
	})
	if err != nil {
		return "", false, err
	}
	return previous, !had || previous != conversationID, nil
}

func (d *DirectChats) Delete(ctx context.Context, participantID string) error {
	if err := checkID(participantID); err != nil {
		return err
	}
	return d.kv.Delete(ctx, BucketDirectChats, []byte(participantID))
}
