// Package testdb gives integration tests a PostgreSQL 16 database with the runner's schema.
package testdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

const (
	Image            = "postgres:16-alpine"
	RunnerRole       = "cb_runner"
	MigrationsEnv    = "CB_TEST_MIGRATIONS"
	DefaultChannel   = "gm"
	DefaultNumber    = "15550100123"
	RoleConnLimit    = 4
	startTimeout     = 3 * time.Minute
	operationTimeout = time.Minute
	wrappedKeySize   = 184
	maxConnections   = "1000"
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

type database struct {
	superDSN   string
	migrations bool
}

type cluster struct {
	container *postgres.PostgresContainer
	db        database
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

func FixturePath() (string, error) {
	wd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	return fixturePathFrom(wd)
}

func fixturePathFrom(dir string) (string, error) {
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return filepath.Join(dir, "proto", "sql", "runner_fixture.sql"), nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("no go.mod above the working directory")
		}
		dir = parent
	}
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
		testcontainers.WithCmdArgs("-c", "max_connections="+maxConnections),
	)
	if err != nil {
		if c != nil {
			_ = testcontainers.TerminateContainer(c)
		}
		return nil, fmt.Errorf("start %s: %w", Image, err)
	}
	cl := &cluster{container: c}
	cl.db.superDSN, err = c.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		_ = testcontainers.TerminateContainer(c)
		return nil, err
	}
	cl.db.migrations = os.Getenv(MigrationsEnv) != ""
	if err := createSchema(ctx, cl.db.superDSN, os.Getenv(MigrationsEnv)); err != nil {
		_ = testcontainers.TerminateContainer(c)
		return nil, err
	}
	return cl, nil
}

func createSchema(ctx context.Context, superDSN, migrationsDir string) error {
	conn, err := pgx.Connect(ctx, superDSN)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(context.Background()) }()
	if migrationsDir != "" {
		migrations, err := loadMigrations(migrationsDir)
		if err != nil {
			return fmt.Errorf("%s: %w", MigrationsEnv, err)
		}
		if err := applyMigrations(ctx, conn, migrations); err != nil {
			return err
		}
	} else {
		path, err := FixturePath()
		if err != nil {
			return fmt.Errorf("schema fixture: %w", err)
		}
		fixture, err := os.ReadFile(filepath.Clean(path))
		if err != nil {
			return fmt.Errorf("schema fixture: %w", err)
		}
		if _, err := conn.PgConn().Exec(ctx, string(fixture)).ReadAll(); err != nil {
			return fmt.Errorf("schema fixture: %w", err)
		}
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
	wrapped, err := randomBytes(wrappedKeySize)
	if err != nil {
		return err
	}
	if _, err := superuser.Exec(ctx, "INSERT INTO tenants (id) VALUES ($1) ON CONFLICT DO NOTHING", tenantID); err != nil {
		return err
	}
	_, err = superuser.Exec(ctx,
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

// NewAccount creates the account with cb_fixture_account, or with Options.Seed and cb_runner_login_provision under CB_TEST_MIGRATIONS.
func NewAccount(t testing.TB, opts ...Options) *Account {
	t.Helper()
	return get(t).db.newAccount(t, opts...)
}

func (d database) newAccount(t testing.TB, opts ...Options) *Account {
	t.Helper()
	if len(opts) > 1 {
		t.Fatal("testdb: at most one Options value")
	}
	var o Options
	if len(opts) == 1 {
		o = opts[0]
	}
	if o.Seed != nil && !d.migrations {
		t.Fatalf("testdb: Options.Seed applies only with %s", MigrationsEnv)
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()

	a := &Account{TenantID: o.TenantID, AccountID: NewAccountID(t), SuperuserDSN: d.superDSN}
	if a.TenantID == "" {
		a.TenantID = NewTenantID(t)
	}
	super, err := pgx.Connect(ctx, d.superDSN)
	if err != nil {
		t.Fatalf("testdb: connect as superuser: %v", err)
	}
	t.Cleanup(func() { _ = super.Close(context.Background()) })
	a.Superuser = super

	pw, err := randomHex(16)
	if err != nil {
		t.Fatal(err)
	}
	if d.migrations {
		a.Role, err = provision(ctx, super, o.Seed, a.TenantID, a.AccountID, pw)
	} else {
		a.Role, err = fixtureAccount(ctx, super, a.TenantID, a.AccountID, pw)
	}
	if err != nil {
		t.Fatalf("testdb: create account: %v", err)
	}
	u, err := url.Parse(d.superDSN)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(a.Role, pw)
	a.DSN = u.String()
	return a
}

func fixtureAccount(ctx context.Context, super *pgx.Conn, tenantID, accountID, password string) (string, error) {
	wrapped, err := randomBytes(wrappedKeySize)
	if err != nil {
		return "", err
	}
	var role string
	err = super.QueryRow(ctx,
		"SELECT cb_fixture_account($1, $2, $3, $4, p_channel => $5, p_expected_number => $6, p_wrapped_key => $7)",
		tenantID, accountID, "cbr_"+accountID[len("acc_"):], password, DefaultChannel, DefaultNumber, wrapped).Scan(&role)
	return role, err
}

func provision(ctx context.Context, super *pgx.Conn, seed SeedFunc, tenantID, accountID, password string) (string, error) {
	if seed == nil {
		seed = DefaultSeed
	}
	if err := seed(ctx, super, tenantID, accountID); err != nil {
		return "", fmt.Errorf("seed: %w", err)
	}
	if _, err := super.Exec(ctx, "SELECT cb_runner_login_provision($1, $2)", accountID, password); err != nil {
		return "", fmt.Errorf("provision the login: %w", err)
	}
	var role string
	err := super.QueryRow(ctx, "SELECT role_name FROM runner_logins WHERE account_id = $1", accountID).Scan(&role)
	return role, err
}

func randomBytes(n int) ([]byte, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return nil, err
	}
	return b, nil
}

func randomHex(n int) (string, error) {
	b, err := randomBytes(n)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
