package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/store"
)

const (
	LeaseEvery = 10 * time.Second
	LeaseTTL   = 30 * time.Second
)

var (
	ErrLeaseLost  = errors.New("app: the account lease was lost")
	ErrLeaseStale = errors.New("app: no lease renewal succeeded within the lease lifetime")
)

type leaser interface {
	Lease(ctx context.Context, instance string) (int64, error)
	Release(ctx context.Context, instance string) error
	Disconnect()
}

type lease struct {
	store    leaser
	instance string
	clock    engine.Clock
	log      *slog.Logger
	lastOK   time.Time
	epoch    int64
}

func newInstanceID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func (l *lease) acquire(ctx context.Context) error {
	l.store.Disconnect()
	for attempt := 1; ; attempt++ {
		sent := l.clock.Now()
		epoch, err := l.store.Lease(ctx, l.instance)
		switch {
		case err == nil:
			l.lastOK, l.epoch = sent, epoch
			l.log.Info("lease acquired", slog.String("event", "lease_acquired"), slog.Int64("epoch", epoch))
			return nil
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.Is(err, store.ErrLeaseHeld):
			if attempt == 1 {
				l.log.Warn("another instance holds the lease, waiting", slog.String("event", "lease_held"))
			}
		case store.Transient(err):
			l.log.Warn("lease call failed, retrying", slog.String("event", "lease_retry"), slog.String("error", err.Error()))
		default:
			return fmt.Errorf("app: lease: %w", err)
		}
		l.store.Disconnect()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-l.clock.After(LeaseEvery):
		}
	}
}

func (l *lease) keep(ctx context.Context) error {
	for {
		wait := LeaseEvery
		left := l.lastOK.Add(LeaseTTL).Sub(l.clock.Now())
		stale := left <= wait
		if stale {
			wait = left
		}
		if wait > 0 {
			select {
			case <-ctx.Done():
				return nil
			case <-l.clock.After(wait):
			}
		}
		if stale {
			return ErrLeaseStale
		}
		if err := l.renew(ctx); err != nil || ctx.Err() != nil {
			return err
		}
	}
}

func (l *lease) hold(ctx context.Context, f *fence) error {
	err := l.keep(ctx)
	if err != nil {
		f.close(context.Background())
	}
	return err
}

func (l *lease) renew(ctx context.Context) error {
	remaining := l.lastOK.Add(LeaseTTL).Sub(l.clock.Now())
	if remaining <= 0 {
		return ErrLeaseStale
	}
	sent := l.clock.Now()
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := l.store.Lease(callCtx, l.instance)
		result <- err
	}()
	var err error
	select {
	case err = <-result:
	case <-l.clock.After(remaining):
		cancel()
		return errors.Join(ErrLeaseStale, <-result)
	case <-ctx.Done():
		cancel()
		if err := <-result; err != nil {
			l.log.Debug("lease renewal cut by shutdown", slog.String("event", "lease_renew_cancelled"))
		}
		return nil
	}
	switch {
	case err == nil:
		l.lastOK = sent
		return nil
	case errors.Is(err, store.ErrLeaseHeld):
		return ErrLeaseLost
	case ctx.Err() != nil:
		return nil
	}
	l.log.Warn("lease renewal failed", slog.String("event", "lease_renew_failed"), slog.String("error", err.Error()))
	return nil
}

func (l *lease) release(ctx context.Context) error {
	return l.store.Release(ctx, l.instance)
}
