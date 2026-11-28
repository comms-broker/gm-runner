// Package store keeps the runner's account row, inbox writes and sealed device store in PostgreSQL.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgconn/ctxwatch"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/comms-broker/gm-runner/internal/keys"
)

const (
	PoolConns            = 1
	MaxConns             = PoolConns + 2
	ApplicationName      = "gm-runner"
	InboxApplicationName = "gm-runner-inbox"
	AuxApplicationName   = "gm-runner-aux"

	setConfigSQL   = "SELECT set_config('app.tenant_id', $1, true), set_config('app.account_id', $2, true)"
	accountSQL     = "SELECT id, tenant_id, channel, expected_number, wrapped_key, sandbox FROM accounts WHERE id = $1"
	cleanupWindow  = 5 * time.Second
	cancelDeadline = 2 * time.Second
)

var (
	ErrInvalidConfig   = errors.New("store: invalid configuration")
	ErrAccountNotFound = errors.New("store: account row not visible")
	ErrClosed          = errors.New("store: closed")
	ErrAccountDeleted  = keys.ErrAccountDeleted

	tenantIDPattern  = regexp.MustCompile(`^ten_[0-9a-f]{16}$`)
	accountIDPattern = regexp.MustCompile(`^acc_[0-9a-f]{16}$`)
)

type Config struct {
	DSN       string
	TenantID  string
	AccountID string
}

type Store struct {
	tenantID  string
	accountID string
	pool      *pgxpool.Pool
	inbox     dedicated
	aux       dedicated
	closed    atomic.Bool
}

type Account struct {
	ID             string
	TenantID       string
	Channel        string
	ExpectedNumber string
	WrappedKey     []byte
	Sandbox        bool
}

func Open(ctx context.Context, cfg Config) (*Store, error) {
	if !tenantIDPattern.MatchString(cfg.TenantID) || !accountIDPattern.MatchString(cfg.AccountID) {
		return nil, fmt.Errorf("%w: malformed tenant or account id", ErrInvalidConfig)
	}
	poolCfg, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("%w: cannot parse the database URL", ErrInvalidConfig)
	}
	poolCfg.MaxConns = PoolConns
	poolCfg.MinConns = 0
	poolCfg.MaxConnIdleTime = 5 * time.Minute
	setApplicationName(poolCfg.ConnConfig, ApplicationName)
	poolCfg.ConnConfig.BuildContextWatcherHandler = cancelOnContext

	inboxCfg, err := dedicatedConfig(cfg.DSN, InboxApplicationName)
	if err != nil {
		return nil, err
	}
	auxCfg, err := dedicatedConfig(cfg.DSN, AuxApplicationName)
	if err != nil {
		return nil, err
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("store: open pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("store: connect: %w", err)
	}
	return &Store{
		tenantID:  cfg.TenantID,
		accountID: cfg.AccountID,
		pool:      pool,
		inbox:     dedicated{cfg: inboxCfg},
		aux:       dedicated{cfg: auxCfg},
	}, nil
}

func dedicatedConfig(dsn, applicationName string) (*pgx.ConnConfig, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("%w: cannot parse the database URL", ErrInvalidConfig)
	}
	setApplicationName(cfg, applicationName)
	cfg.BuildContextWatcherHandler = cancelOnContext
	return cfg, nil
}

func cancelOnContext(pc *pgconn.PgConn) ctxwatch.Handler {
	return &pgconn.CancelRequestContextWatcherHandler{Conn: pc, DeadlineDelay: cancelDeadline}
}

func setApplicationName(cfg *pgx.ConnConfig, name string) {
	if _, ok := cfg.RuntimeParams["application_name"]; !ok {
		cfg.RuntimeParams["application_name"] = name
	}
}

func (s *Store) Close() {
	if s.closed.Swap(true) {
		return
	}
	s.inbox.close()
	s.aux.close()
	s.pool.Close()
}

// Disconnect closes every connection the store holds; the next call opens what it needs again.
func (s *Store) Disconnect() {
	if s.closed.Load() {
		return
	}
	s.inbox.close()
	s.aux.close()
	s.pool.Reset()
}

func (s *Store) batch() *pgx.Batch {
	b := &pgx.Batch{}
	b.Queue(setConfigSQL, s.tenantID, s.accountID)
	return b
}

func (s *Store) txBatch() *pgx.Batch {
	b := &pgx.Batch{}
	b.BeginTx(pgx.TxOptions{})
	b.Queue(setConfigSQL, s.tenantID, s.accountID)
	return b
}

func execAll(br pgx.BatchResults, n int) error {
	var first error
	for range n {
		if _, err := br.Exec(); err != nil && first == nil {
			first = err
		}
	}
	if err := br.Close(); err != nil && first == nil {
		first = err
	}
	return first
}

func cleanupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), cleanupWindow)
}

func (s *Store) Account(ctx context.Context) (Account, error) {
	if s.closed.Load() {
		return Account{}, ErrClosed
	}
	b := s.batch()
	b.Queue(accountSQL, s.accountID)
	br := s.pool.SendBatch(ctx, b)
	defer func() { _ = br.Close() }()
	if _, err := br.Exec(); err != nil {
		return Account{}, fmt.Errorf("store: account: %w", err)
	}
	var (
		a       Account
		channel *string
		number  *string
		sandbox *bool
	)
	err := br.QueryRow().Scan(&a.ID, &a.TenantID, &channel, &number, &a.WrappedKey, &sandbox)
	if errors.Is(err, pgx.ErrNoRows) {
		return Account{}, ErrAccountNotFound
	}
	if err != nil {
		return Account{}, fmt.Errorf("store: account: %w", err)
	}
	if err := br.Close(); err != nil {
		return Account{}, fmt.Errorf("store: account: %w", err)
	}
	if a.ID != s.accountID || a.TenantID != s.tenantID {
		return Account{}, ErrAccountNotFound
	}
	if a.WrappedKey == nil {
		return Account{}, ErrAccountDeleted
	}
	if channel != nil {
		a.Channel = *channel
	}
	if number != nil {
		a.ExpectedNumber = *number
	}
	if sandbox != nil {
		a.Sandbox = *sandbox
	}
	return a, nil
}

func (a Account) String() string {
	return fmt.Sprintf("store.Account{ID:%s TenantID:%s Channel:%s Sandbox:%t}", a.ID, a.TenantID, a.Channel, a.Sandbox)
}

func (a Account) GoString() string { return a.String() }

func (a Account) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, a.String()) }

func (a Account) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("id", a.ID),
		slog.String("tenant_id", a.TenantID),
		slog.String("channel", a.Channel),
		slog.Bool("sandbox", a.Sandbox),
	)
}

func (a Account) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		ID       string `json:"id"`
		TenantID string `json:"tenant_id"`
		Channel  string `json:"channel"`
		Sandbox  bool   `json:"sandbox"`
	}{a.ID, a.TenantID, a.Channel, a.Sandbox})
}
