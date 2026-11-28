// SPDX-License-Identifier: Apache-2.0

package suite

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/comms-broker/gm-runner/conformance/awstest"
)

const (
	postgresImage = "postgres:16-alpine"
	kmsKeyID      = "conformance-tenant-key"
	bucketName    = "cb-conformance-history"
	busName       = "cb-conformance-runner"
	awsRegion     = "eu-west-1"
	sqlTimeout    = 30 * time.Second
)

var migrationFile = regexp.MustCompile(`^[0-9]+_[A-Za-z0-9_]+\.sql$`)

type world struct {
	p          Profile
	super      *pgxpool.Pool
	dbHost     string
	dbPort     string
	dbName     string
	aws        *awstest.Server
	awsURL     string
	bodies     *bodyLog
	cellSecret []byte
}

type bodyLog struct {
	mu     sync.Mutex
	bodies [][]byte
}

func (b *bodyLog) add(p []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.bodies = append(b.bodies, p)
}

func (b *bodyLog) contains(s string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.ContainsFunc(b.bodies, func(p []byte) bool { return bytes.Contains(p, []byte(s)) })
}

func newWorld(t *testing.T, p Profile) *world {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	w := &world{p: p, dbName: "conformance", bodies: &bodyLog{}, cellSecret: randomBytes(t, 32)}
	pg, err := postgres.Run(ctx, postgresImage,
		postgres.WithDatabase(w.dbName), postgres.WithUsername("postgres"), postgres.WithPassword("conformance"),
		testcontainers.WithCmd("postgres", "-c", "max_connections=400", "-c", "fsync=off"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(2*time.Minute)),
	)
	if err != nil {
		t.Fatalf("start PostgreSQL 16 through testcontainers (the suite needs Docker): %v", err)
	}
	t.Cleanup(func() {
		if err := testcontainers.TerminateContainer(pg); err != nil {
			t.Errorf("terminate PostgreSQL: %v", err)
		}
	})
	dsn, err := pg.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	host, err := pg.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	port, err := pg.MappedPort(ctx, "5432/tcp")
	if err != nil {
		t.Fatal(err)
	}
	w.dbHost, w.dbPort = host, port.Port()
	if w.dbHost == "localhost" {
		w.dbHost = "127.0.0.1"
	}
	if w.super, err = pgxpool.New(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.super.Close)
	w.applySchema(t, ctx)

	w.aws = awstest.New(awstest.WithBuckets(bucketName), awstest.WithKeys(kmsKeyID), awstest.WithRegion(awsRegion))
	t.Cleanup(w.aws.Close)
	recorder := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(rw, "unreadable body", http.StatusBadRequest)
			return
		}
		var head bytes.Buffer
		_ = r.Header.Write(&head)
		w.bodies.add(slices.Concat([]byte(r.Method+" "+r.URL.String()+"\n"), head.Bytes(), body))
		r.Body = io.NopCloser(bytes.NewReader(body))
		w.aws.Handler().ServeHTTP(rw, r)
	}))
	t.Cleanup(recorder.Close)
	w.awsURL = recorder.URL
	return w
}

func (w *world) applySchema(t *testing.T, ctx context.Context) {
	if w.p.Migrations == "" {
		if _, err := w.super.Exec(ctx, fixtureSQL); err != nil {
			t.Fatalf("apply suite/schema/runner_fixture.sql: %v", err)
		}
		return
	}
	entries, err := os.ReadDir(w.p.Migrations)
	if err != nil {
		t.Fatalf("read the migrations in %s: %v", w.p.Migrations, err)
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && migrationFile.MatchString(e.Name()) {
			names = append(names, e.Name())
		}
	}
	slices.Sort(names)
	if len(names) == 0 {
		t.Fatalf("no goose migrations in %s", w.p.Migrations)
	}
	for _, name := range names {
		raw, err := os.ReadFile(filepath.Join(w.p.Migrations, name))
		if err != nil {
			t.Fatal(err)
		}
		up, _, _ := strings.Cut(string(raw), "-- +goose Down")
		if _, err := w.super.Exec(ctx, up); err != nil {
			t.Fatalf("apply migration %s: %v", name, err)
		}
	}
}

func randomBytes(t testing.TB, n int) []byte {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

func randomHex(t testing.TB, n int) string { return hex.EncodeToString(randomBytes(t, n)) }

type Account struct {
	w        *world
	Tenant   string
	ID       string
	Role     string
	Password string
	Number   string
	Master   []byte
	Token    string

	mu    sync.Mutex
	extra []string
}

func (a *Account) addSensitive(s ...string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.extra = append(a.extra, s...)
}

func (a *Account) sensitiveValues() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Concat([]string{a.Number, a.Token, a.Password}, a.w.p.Sensitive, a.extra)
}

type accountOptions struct {
	nullKey bool
	number  string
}

func (w *world) account(t *testing.T, o accountOptions) *Account {
	t.Helper()
	h := randomHex(t, 8)
	a := &Account{w: w, Tenant: "ten_" + randomHex(t, 8), ID: "acc_" + h, Role: "cbr_" + h, Password: "pw" + randomHex(t, 20), Number: w.p.ExpectedNumber, Master: randomBytes(t, 32)}
	if o.number != "" {
		a.Number = o.number
	}
	a.Token = RunnerToken(w.cellSecret, a.ID)
	var wrapped []byte
	if !o.nullKey {
		var err error
		if wrapped, err = w.aws.Encrypt(kmsKeyID, a.Master, map[string]string{"cb:tenant": a.Tenant, "cb:account": a.ID}); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), sqlTimeout)
	defer cancel()
	if w.p.Migrations == "" {
		w.exec(t, ctx, `SELECT cb_fixture_account($1, $2, $3, $4, p_channel => $5, p_expected_number => $6, p_wrapped_key => $7, p_sandbox => true)`,
			a.Tenant, a.ID, a.Role, a.Password, w.p.ChannelName, w.p.ExpectedNumber, wrapped)
		return a
	}
	w.exec(t, ctx, `INSERT INTO tenants (id, name, residency) VALUES ($1, 'conformance', 'eu')`, a.Tenant)
	if o.nullKey {
		w.exec(t, ctx, `INSERT INTO accounts (id, tenant_id, channel, expected_number, sandbox, billing_status, deletion_requested_at, deletion_due_at)
			VALUES ($1, $2, $3, $4, true, 'sandbox', now(), now() + interval '1 hour')`, a.ID, a.Tenant, w.p.ChannelName, w.p.ExpectedNumber)
	} else {
		w.exec(t, ctx, `INSERT INTO accounts (id, tenant_id, channel, expected_number, sandbox, billing_status, wrapped_key, key_id)
			VALUES ($1, $2, $3, $4, true, 'sandbox', $5, $6)`, a.ID, a.Tenant, w.p.ChannelName, w.p.ExpectedNumber, wrapped, hex.EncodeToString(KeyID(a.Master)))
	}
	w.exec(t, ctx, `SELECT cb_runner_login_provision($1, $2)`, a.ID, a.Password)
	return a
}

func (w *world) exec(t testing.TB, ctx context.Context, sql string, args ...any) {
	t.Helper()
	if _, err := w.super.Exec(ctx, sql, args...); err != nil {
		t.Fatalf("superuser %s: %v", oneLine(sql), err)
	}
}

func oneLine(s string) string { return strings.Join(strings.Fields(s), " ") }

func (a *Account) DSN() string {
	return fmt.Sprintf("postgres://%s:%s@%s/%s?sslmode=disable", a.Role, a.Password, net.JoinHostPort(a.w.dbHost, a.w.dbPort), a.w.dbName)
}

func (a *Account) super(t testing.TB, sql string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), sqlTimeout)
	defer cancel()
	a.w.exec(t, ctx, sql, args...)
}

func (a *Account) count(t testing.TB, sql string, args ...any) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), sqlTimeout)
	defer cancel()
	var n int
	if err := a.w.super.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		t.Fatalf("superuser %s: %v", oneLine(sql), err)
	}
	return n
}

type inboxRow struct {
	Seq      int64
	Tenant   string
	Account  string
	Payload  []byte
	Received time.Time
}

func (a *Account) rows(t testing.TB, minSeq int64) []inboxRow {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), sqlTimeout)
	defer cancel()
	rows, err := a.w.super.Query(ctx, `SELECT seq, tenant_id, account_id, payload, received_at FROM inbox WHERE account_id = $1 AND seq > $2 ORDER BY seq`, a.ID, minSeq)
	if err != nil {
		t.Fatalf("read the inbox: %v", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (inboxRow, error) {
		var x inboxRow
		err := r.Scan(&x.Seq, &x.Tenant, &x.Account, &x.Payload, &x.Received)
		return x, err
	})
	if err != nil {
		t.Fatalf("read the inbox: %v", err)
	}
	return out
}

func (a *Account) inboxCount(t testing.TB) int {
	return a.count(t, `SELECT count(*) FROM inbox WHERE account_id = $1`, a.ID)
}

func (a *Account) deviceRows(t testing.TB) int {
	return a.count(t, `SELECT count(*) FROM device_store WHERE account_id = $1`, a.ID)
}
