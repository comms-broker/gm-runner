package store

import (
	"context"
	"errors"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var ErrRetryable = errors.New("store: transient database error")

type dedicated struct {
	cfg  *pgx.ConnConfig
	lock fifo
	conn *pgx.Conn
}

func (d *dedicated) do(ctx context.Context, closed func() bool, fn func(*pgx.Conn) error) error {
	if err := d.lock.lock(ctx); err != nil {
		return err
	}
	defer d.lock.unlock()
	if closed() {
		return ErrClosed
	}
	for attempt := 0; ; attempt++ {
		conn, dialed, err := d.connect(ctx)
		if err != nil {
			return classifyConnect(ctx, err)
		}
		err = fn(conn)
		if err == nil {
			return nil
		}
		if reusable(conn, err) {
			return classify(ctx, err, false)
		}
		d.drop()
		if dialed || attempt > 0 || ctx.Err() != nil {
			return classify(ctx, err, true)
		}
	}
}

func (d *dedicated) connect(ctx context.Context) (*pgx.Conn, bool, error) {
	if d.conn != nil && !d.conn.IsClosed() {
		return d.conn, false, nil
	}
	d.conn = nil
	conn, err := pgx.ConnectConfig(ctx, d.cfg.Copy())
	if err != nil {
		return nil, true, err
	}
	d.conn = conn
	return conn, true, nil
}

func (d *dedicated) drop() {
	if d.conn == nil {
		return
	}
	ctx, cancel := cleanupContext(context.Background())
	defer cancel()
	_ = d.conn.Close(ctx)
	d.conn = nil
}

func (d *dedicated) close() {
	d.lock.lockUncancellable()
	d.drop()
	d.lock.unlock()
}

func reusable(conn *pgx.Conn, err error) bool {
	if conn.IsClosed() {
		return false
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	switch strings.ToUpper(pgErr.Severity) {
	case "FATAL", "PANIC":
		return false
	}
	return !strings.HasPrefix(pgErr.Code, "08") && !strings.HasPrefix(pgErr.Code, "57")
}

func classify(ctx context.Context, err error, connectionLost bool) error {
	var pgErr *pgconn.PgError
	switch {
	case errors.As(err, &pgErr):
		if pgErr.Code == backlogFullCode {
			return ErrBacklogFull
		}
		if transientCode(pgErr.Code) {
			return errors.Join(ErrRetryable, err)
		}
	case connectionLost && ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded):
		return errors.Join(ErrRetryable, err)
	}
	return err
}

func transientCode(code string) bool {
	switch code {
	case "40001", "40P01", "57P01", backlogFullCode:
		return true
	}
	return strings.HasPrefix(code, "08")
}

func Transient(err error) bool {
	if errors.Is(err, ErrBacklogFull) || errors.Is(err, ErrRetryable) {
		return true
	}
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && transientCode(pgErr.Code)
}

type fifo struct {
	mu      sync.Mutex
	held    bool
	waiters []chan struct{}
}

func (f *fifo) lock(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	if !f.held {
		f.held = true
		f.mu.Unlock()
		return nil
	}
	ch := make(chan struct{})
	f.waiters = append(f.waiters, ch)
	f.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	select {
	case <-ch:
		f.handOff()
	default:
		for i, w := range f.waiters {
			if w == ch {
				f.waiters = append(f.waiters[:i], f.waiters[i+1:]...)
				break
			}
		}
	}
	return ctx.Err()
}

func (f *fifo) lockUncancellable() {
	_ = f.lock(context.Background())
}

func (f *fifo) unlock() {
	f.mu.Lock()
	f.handOff()
	f.mu.Unlock()
}

func (f *fifo) handOff() {
	if len(f.waiters) == 0 {
		f.held = false
		return
	}
	next := f.waiters[0]
	f.waiters[0] = nil
	f.waiters = f.waiters[1:]
	close(next)
}

func classifyConnect(ctx context.Context, err error) error {
	if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && permanentConnectCode(pgErr.Code) {
		return err
	}
	return errors.Join(ErrRetryable, err)
}

func permanentConnectCode(code string) bool {
	return strings.HasPrefix(code, "28") || code == "3D000" || code == "42501"
}
