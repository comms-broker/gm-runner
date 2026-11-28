// Package testdb gives integration tests a PostgreSQL 16 database with the runner's schema.
package testdb

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

//go:embed schema.sql
var schemaSQL string

const (
	Image            = "postgres:16-alpine"
	RunnerRole       = "cb_runner"
	MigrationsEnv    = "CB_TEST_MIGRATIONS"
	DefaultChannel   = "gm"
	DefaultNumber    = "15550100123"
	startTimeout     = 3 * time.Minute
	operationTimeout = time.Minute
)

type SeedFunc func(ctx context.Context, superuser *pgx.Conn, tenantID, accountID string) error

type Options struct {
	TenantID string
	Seed     SeedFunc
}

type Account struct {
	TenantID     string
	AccountID    string
	Role         string
	DSN          string
	SuperuserDSN string
	Superuser    *pgx.Conn
}

type cluster struct {
	container *postgres.PostgresContainer
	superDSN  string
}

var (
	once      sync.Once
	shared    *cluster
	sharedErr error
)

func Main(m *testing.M) {
	code := m.Run()
	if shared != nil {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		_ = testcontainers.TerminateContainer(shared.container, testcontainers.StopContext(ctx))
		cancel()
	}
	os.Exit(code)
}

func get(t testing.TB) *cluster {
	t.Helper()
	once.Do(func() {
		shared, sharedErr = start()
	})
	if sharedErr != nil {
		t.Fatalf("testdb: %v", sharedErr)
	}
	return shared
}

func start() (*cluster, error) {
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	defer cancel()
	pw, err := randomHex(16)
	if err != nil {
		return nil, err
	}
	c, err := postgres.Run(ctx, Image,
		postgres.WithDatabase("cb"),
		postgres.WithUsername("postgres"),
		postgres.WithPassword(pw),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		if c != nil {
			_ = testcontainers.TerminateContainer(c)
		}
		return nil, fmt.Errorf("start %s: %w", Image, err)
	}
	cl := &cluster{container: c}
	cl.superDSN, err = c.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		_ = testcontainers.TerminateContainer(c)
		return nil, err
	}
	if err := cl.createSchema(ctx); err != nil {
		_ = testcontainers.TerminateContainer(c)
		return nil, err
	}
	return cl, nil
}

func (c *cluster) createSchema(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, c.superDSN)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(context.Background()) }()
	if dir := os.Getenv(MigrationsEnv); dir != "" {
		migrations, err := loadMigrations(dir)
		if err != nil {
			return fmt.Errorf("%s: %w", MigrationsEnv, err)
		}
		if err := applyMigrations(ctx, conn, migrations); err != nil {
			return err
		}
	} else if _, err := conn.PgConn().Exec(ctx, schemaSQL).ReadAll(); err != nil {
		return fmt.Errorf("schema fixture: %w", err)
	}
	var canLogin, bypass bool
	err = conn.QueryRow(ctx, "SELECT rolcanlogin, rolbypassrls FROM pg_roles WHERE rolname = $1", RunnerRole).Scan(&canLogin, &bypass)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("the schema does not create the role %s", RunnerRole)
	}
	if err != nil {
		return err
	}
	if canLogin || bypass {
		return fmt.Errorf("role %s must be NOLOGIN and NOBYPASSRLS", RunnerRole)
	}
	return nil
}

func DefaultSeed(ctx context.Context, superuser *pgx.Conn, tenantID, accountID string) error {
	wrapped := make([]byte, 184)
	if _, err := rand.Read(wrapped); err != nil {
		return err
	}
	_, err := superuser.Exec(ctx,
		"INSERT INTO accounts (id, tenant_id, channel, expected_number, wrapped_key, sandbox) VALUES ($1, $2, $3, $4, $5, false)",
		accountID, tenantID, DefaultChannel, DefaultNumber, wrapped)
	return err
}

func NewTenantID(t testing.TB) string {
	t.Helper()
	h, err := randomHex(8)
	if err != nil {
		t.Fatal(err)
	}
	return "ten_" + h
}

func NewAccountID(t testing.TB) string {
	t.Helper()
	h, err := randomHex(8)
	if err != nil {
		t.Fatal(err)
	}
	return "acc_" + h
}

func NewAccount(t testing.TB, opts ...Options) *Account {
	t.Helper()
	if len(opts) > 1 {
		t.Fatal("testdb: at most one Options value")
	}
	var o Options
	if len(opts) == 1 {
		o = opts[0]
	}
	c := get(t)
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()

	a := &Account{TenantID: o.TenantID, AccountID: NewAccountID(t), SuperuserDSN: c.superDSN}
	if a.TenantID == "" {
		a.TenantID = NewTenantID(t)
	}
	super, err := pgx.Connect(ctx, c.superDSN)
	if err != nil {
		t.Fatalf("testdb: connect as superuser: %v", err)
	}
	t.Cleanup(func() { _ = super.Close(context.Background()) })
	a.Superuser = super

	seed := o.Seed
	if seed == nil {
		seed = DefaultSeed
	}
	if err := seed(ctx, super, a.TenantID, a.AccountID); err != nil {
		t.Fatalf("testdb: seed: %v", err)
	}

	pw, err := randomHex(16)
	if err != nil {
		t.Fatal(err)
	}
	a.Role = "cbr_" + a.AccountID[len("acc_"):]
	create := fmt.Sprintf("CREATE ROLE %s LOGIN NOBYPASSRLS PASSWORD '%s' IN ROLE %s",
		pgx.Identifier{a.Role}.Sanitize(), pw, pgx.Identifier{RunnerRole}.Sanitize())
	if _, err := super.Exec(ctx, create); err != nil {
		t.Fatalf("testdb: create login role: %v", err)
	}
	u, err := url.Parse(c.superDSN)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(a.Role, pw)
	a.DSN = u.String()
	return a
}

func randomHex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
