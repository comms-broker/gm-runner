package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/comms-broker/gm-runner/internal/seal"
)

const (
	insertInboxSQL  = "INSERT INTO inbox (tenant_id, account_id, payload) VALUES ($1, $2, $3)"
	inboxBacklogSQL = "SELECT inbox_backlog($1)"
	backlogFullCode = "53400"
)

var (
	ErrBacklogFull    = errors.New("store: inbox backlog is at its cap")
	ErrInvalidPayload = errors.New("store: inbox payload is not a sealed value")
)

type inbox struct {
	cfg  *pgx.ConnConfig
	lock fifo
	conn *pgx.Conn
}

func (s *Store) AppendInbox(ctx context.Context, sealed []byte) error {
	if len(sealed) < seal.Overhead || sealed[0] != seal.Version {
		return ErrInvalidPayload
	}
	if s.closed.Load() {
		return ErrClosed
	}
	if err := s.inbox.lock.lock(ctx); err != nil {
		return fmt.Errorf("store: inbox: %w", err)
	}
	defer s.inbox.lock.unlock()
	if s.closed.Load() {
		return ErrClosed
	}
	for attempt := 0; ; attempt++ {
		conn, dialed, err := s.inbox.connect(ctx)
		if err != nil {
			return fmt.Errorf("store: inbox connect: %w", err)
		}
		err = s.insertInbox(ctx, conn, sealed)
		if err == nil {
			return nil
		}
		if reusable(conn, err) {
			return inboxError(err)
		}
		s.inbox.drop()
		if dialed || attempt > 0 || ctx.Err() != nil {
			return inboxError(err)
		}
	}
}

func (s *Store) insertInbox(ctx context.Context, conn *pgx.Conn, sealed []byte) error {
	b := s.batch()
	b.Queue(insertInboxSQL, s.tenantID, s.accountID, sealed)
	return execAll(conn.SendBatch(ctx, b), 2)
}

func inboxError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == backlogFullCode {
		return ErrBacklogFull
	}
	return fmt.Errorf("store: inbox insert: %w", err)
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

func (in *inbox) connect(ctx context.Context) (*pgx.Conn, bool, error) {
	if in.conn != nil && !in.conn.IsClosed() {
		return in.conn, false, nil
	}
	in.conn = nil
	conn, err := pgx.ConnectConfig(ctx, in.cfg.Copy())
	if err != nil {
		return nil, true, err
	}
	in.conn = conn
	return conn, true, nil
}

func (in *inbox) drop() {
	if in.conn == nil {
		return
	}
	ctx, cancel := cleanupContext(context.Background())
	defer cancel()
	_ = in.conn.Close(ctx)
	in.conn = nil
}

func (s *Store) InboxBacklog(ctx context.Context) (int64, error) {
	if s.closed.Load() {
		return 0, ErrClosed
	}
	b := s.batch()
	b.Queue(inboxBacklogSQL, s.accountID)
	br := s.pool.SendBatch(ctx, b)
	defer func() { _ = br.Close() }()
	if _, err := br.Exec(); err != nil {
		return 0, fmt.Errorf("store: inbox backlog: %w", err)
	}
	var n *int64
	if err := br.QueryRow().Scan(&n); err != nil {
		return 0, fmt.Errorf("store: inbox backlog: %w", err)
	}
	if err := br.Close(); err != nil {
		return 0, fmt.Errorf("store: inbox backlog: %w", err)
	}
	if n == nil {
		return 0, nil
	}
	return *n, nil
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
