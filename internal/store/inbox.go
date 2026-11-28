package store

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/comms-broker/gm-runner/internal/seal"
)

const (
	MaxInboxPayload = 1 << 20

	insertInboxSQL  = "INSERT INTO inbox (tenant_id, account_id, payload) VALUES ($1, $2, $3)"
	inboxBacklogSQL = "SELECT inbox_backlog($1)"
	leaseSQL        = "SELECT cb_runner_lease($1)"
	releaseSQL      = "SELECT cb_runner_release($1)"
	backlogFullCode = "53400"
	leaseHeldCode   = "55P03"
)

var (
	ErrBacklogFull     = errors.New("store: inbox backlog is at its cap")
	ErrInvalidPayload  = errors.New("store: inbox payload is not a sealed value")
	ErrPayloadTooLarge = errors.New("store: inbox payload is over 1 MiB")
	ErrLeaseHeld       = errors.New("store: another runner instance holds the lease")
	ErrInvalidInstance = errors.New("store: a runner instance id is 16 to 64 lowercase hex digits")

	instancePattern = regexp.MustCompile(`^[0-9a-f]{16,64}$`)
)

func (s *Store) AppendInbox(ctx context.Context, sealed []byte) error {
	if len(sealed) < seal.Overhead || sealed[0] != seal.Version {
		return ErrInvalidPayload
	}
	if len(sealed) > MaxInboxPayload {
		return ErrPayloadTooLarge
	}
	if s.closed.Load() {
		return ErrClosed
	}
	err := s.inbox.do(ctx, s.closed.Load, func(conn *pgx.Conn) error {
		b := s.batch()
		b.Queue(insertInboxSQL, s.tenantID, s.accountID, sealed)
		return execAll(conn.SendBatch(ctx, b), b.Len())
	})
	return wrap("inbox insert", err)
}

func (s *Store) InboxBacklog(ctx context.Context) (int64, error) {
	var n *int64
	err := s.auxQueryRow(ctx, inboxBacklogSQL, s.accountID, &n)
	if err != nil {
		return 0, wrap("inbox backlog", err)
	}
	if n == nil {
		return 0, nil
	}
	return *n, nil
}

func (s *Store) Lease(ctx context.Context, instance string) (int64, error) {
	if !instancePattern.MatchString(instance) {
		return 0, ErrInvalidInstance
	}
	var epoch int64
	err := s.auxQueryRow(ctx, leaseSQL, instance, &epoch)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == leaseHeldCode {
		return 0, ErrLeaseHeld
	}
	if err != nil {
		return 0, wrap("lease", err)
	}
	return epoch, nil
}

func (s *Store) Release(ctx context.Context, instance string) error {
	if !instancePattern.MatchString(instance) {
		return ErrInvalidInstance
	}
	var released bool
	return wrap("release", s.auxQueryRow(ctx, releaseSQL, instance, &released))
}

func (s *Store) auxQueryRow(ctx context.Context, sql string, arg, dest any) error {
	if s.closed.Load() {
		return ErrClosed
	}
	return s.aux.do(ctx, s.closed.Load, func(conn *pgx.Conn) error {
		b := s.batch()
		b.Queue(sql, arg)
		br := conn.SendBatch(ctx, b)
		defer func() { _ = br.Close() }()
		if _, err := br.Exec(); err != nil {
			return err
		}
		if err := br.QueryRow().Scan(dest); err != nil {
			return err
		}
		return br.Close()
	})
}

func wrap(op string, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrBacklogFull), errors.Is(err, ErrClosed):
		return err
	}
	return fmt.Errorf("store: %s: %w", op, err)
}
