package store_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/comms-broker/gm-runner/internal/keys"
	"github.com/comms-broker/gm-runner/internal/seal"
	"github.com/comms-broker/gm-runner/internal/store"
	"github.com/comms-broker/gm-runner/internal/testdb"
)

func TestMain(m *testing.M) { testdb.Main(m) }

const setConfigSQL = "SELECT set_config('app.tenant_id', $1, true), set_config('app.account_id', $2, true)"

var sharedKey = bytes.Repeat([]byte{0x42}, 32)

type fixture struct {
	acc    *testdb.Account
	store  *store.Store
	kv     *store.KV
	master *keys.Master
	inbox  *seal.Sealer
}

func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func newFixture(t *testing.T, acc *testdb.Account, key []byte) *fixture {
	t.Helper()
	return openFixture(t, acc, acc.TenantID, acc.AccountID, key)
}

func openFixture(t *testing.T, acc *testdb.Account, tenantID, accountID string, key []byte) *fixture {
	t.Helper()
	s, err := store.Open(ctxT(t), store.Config{DSN: acc.DSN, TenantID: tenantID, AccountID: accountID})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	m, err := keys.FromBytes(key)
	if err != nil {
		t.Fatal(err)
	}
	ds, err := m.Sealer(keys.LabelDeviceStore, tenantID, accountID)
	if err != nil {
		t.Fatal(err)
	}
	in, err := m.Sealer(keys.LabelInboxSeal, tenantID, accountID)
	if err != nil {
		t.Fatal(err)
	}
	kv, err := s.DeviceStore(ds)
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{acc: acc, store: s, kv: kv, master: m, inbox: in}
}

func (f *fixture) sealEvent(t *testing.T, text string) []byte {
	t.Helper()
	b, err := f.inbox.Seal([]byte(text))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (f *fixture) inboxEvents(t *testing.T) []string {
	t.Helper()
	rows, err := f.acc.Superuser.Query(ctxT(t), "SELECT payload FROM inbox WHERE account_id = $1 ORDER BY seq", f.acc.AccountID)
	if err != nil {
		t.Fatal(err)
	}
	payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, 0, len(payloads))
	for _, p := range payloads {
		pt, err := f.inbox.Open(p)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, string(pt))
	}
	return out
}

func runnerConn(t *testing.T, acc *testdb.Account) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(ctxT(t), acc.DSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func asRunner(ctx context.Context, conn *pgx.Conn, tenantID, accountID, sql string, args ...any) (pgconn.CommandTag, error) {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if tenantID != "" || accountID != "" {
		if _, err := tx.Exec(ctx, setConfigSQL, tenantID, accountID); err != nil {
			return pgconn.CommandTag{}, err
		}
	}
	tag, err := tx.Exec(ctx, sql, args...)
	if err != nil {
		return tag, err
	}
	return tag, tx.Commit(ctx)
}

func countAsRunner(t *testing.T, conn *pgx.Conn, tenantID, accountID, sql string, args ...any) int64 {
	t.Helper()
	ctx := ctxT(t)
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if tenantID != "" || accountID != "" {
		if _, err := tx.Exec(ctx, setConfigSQL, tenantID, accountID); err != nil {
			t.Fatal(err)
		}
	}
	var n int64
	if err := tx.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return n
}

func sqlState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

func TestOpenRejectsBadConfig(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	ctx := ctxT(t)
	bad := []store.Config{
		{DSN: acc.DSN, TenantID: "ten_x", AccountID: acc.AccountID},
		{DSN: acc.DSN, TenantID: acc.TenantID, AccountID: "acc_0123"},
		{DSN: acc.DSN, TenantID: acc.TenantID, AccountID: strings.ToUpper(acc.AccountID)},
		{DSN: "postgres://u:s3cretpw@[::1:5432/x", TenantID: acc.TenantID, AccountID: acc.AccountID},
	}
	for i, c := range bad {
		s, err := store.Open(ctx, c)
		if !errors.Is(err, store.ErrInvalidConfig) || s != nil {
			t.Errorf("%d: got %v", i, err)
		}
		if err != nil && strings.Contains(err.Error(), "s3cretpw") {
			t.Errorf("%d: error carries the password", i)
		}
	}
}

func TestAccount(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	got, err := f.store.Account(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var want store.Account
	if err := acc.Superuser.QueryRow(ctx, "SELECT id, tenant_id, channel, expected_number, wrapped_key, sandbox FROM accounts WHERE id = $1", acc.AccountID).
		Scan(&want.ID, &want.TenantID, &want.Channel, &want.ExpectedNumber, &want.WrappedKey, &want.Sandbox); err != nil {
		t.Fatal(err)
	}
	if got.ID != want.ID || got.TenantID != want.TenantID || got.Channel != want.Channel ||
		got.ExpectedNumber != want.ExpectedNumber || !bytes.Equal(got.WrappedKey, want.WrappedKey) || got.Sandbox != want.Sandbox {
		t.Fatal("account row differs from the database")
	}
}

func TestAccountNotFound(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	ctx := ctxT(t)
	for _, ids := range [][2]string{
		{acc.TenantID, testdb.NewAccountID(t)},
		{testdb.NewTenantID(t), acc.AccountID},
	} {
		f := openFixture(t, acc, ids[0], ids[1], sharedKey)
		if _, err := f.store.Account(ctx); !errors.Is(err, store.ErrAccountNotFound) {
			t.Fatalf("got %v", err)
		}
	}
}

func TestAccountDoesNotPrintSecrets(t *testing.T) {
	a := store.Account{ID: "acc_0000000000000001", TenantID: "ten_0000000000000001", Channel: "gm", ExpectedNumber: "15550100123", WrappedKey: []byte("wrapped-secret")}
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("x", "account", a)
	j, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	outs := []string{buf.String(), string(j)}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%x"} {
		outs = append(outs, fmt.Sprintf(verb, a), fmt.Sprintf(verb, &a), fmt.Sprintf(verb, struct{ A store.Account }{a}))
	}
	for _, o := range outs {
		if strings.Contains(o, "15550100123") || strings.Contains(o, "wrapped-secret") || strings.Contains(o, "7772617070") {
			t.Fatalf("secret printed: %s", o)
		}
		if !strings.Contains(o, "acc_0000000000000001") && !strings.Contains(o, "6163635f") {
			t.Fatalf("id missing: %s", o)
		}
	}
}

func TestClose(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	if err := f.store.AppendInbox(ctx, f.sealEvent(t, "before")); err != nil {
		t.Fatal(err)
	}
	f.store.Close()
	f.store.Close()
	if err := f.store.AppendInbox(ctx, f.sealEvent(t, "after")); !errors.Is(err, store.ErrClosed) {
		t.Fatalf("append after close: %v", err)
	}
	if _, _, err := f.kv.Get(ctx, "b", []byte("n")); !errors.Is(err, store.ErrClosed) {
		t.Fatalf("get after close: %v", err)
	}
	if _, err := f.store.Account(ctx); !errors.Is(err, store.ErrClosed) {
		t.Fatalf("account after close: %v", err)
	}
}

func TestCloseFinishesTheInboxWriteInFlight(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	release := blockInbox(t, acc)
	appended := make(chan error, 1)
	go func() { appended <- f.store.AppendInbox(ctx, f.sealEvent(t, "in flight")) }()
	waitForLockWait(t, acc)
	closed := make(chan struct{})
	go func() {
		f.store.Close()
		close(closed)
	}()
	select {
	case <-closed:
		t.Fatal("Close returned before the write in flight finished")
	case <-time.After(300 * time.Millisecond):
	}
	release()
	if err := <-appended; err != nil {
		t.Fatal(err)
	}
	<-closed
	if got := f.inboxEvents(t); len(got) != 1 || got[0] != "in flight" {
		t.Fatalf("inbox %q", got)
	}
}

func blockInbox(t *testing.T, acc *testdb.Account) func() {
	t.Helper()
	ctx := ctxT(t)
	conn, err := pgx.Connect(ctx, acc.SuperuserDSN)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "SELECT 1 FROM accounts WHERE id = $1 FOR UPDATE", acc.AccountID); err != nil {
		t.Fatal(err)
	}
	done := false
	release := func() {
		if done {
			return
		}
		done = true
		_ = tx.Rollback(ctx)
		_ = conn.Close(ctx)
	}
	t.Cleanup(release)
	return release
}

func waitForLockWait(t *testing.T, acc *testdb.Account) {
	t.Helper()
	ctx := ctxT(t)
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		var n int
		if err := acc.Superuser.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename = $1 AND wait_event_type = 'Lock'", acc.Role).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("the runner never waited on the lock")
}
