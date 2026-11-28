package store_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/comms-broker/gm-runner/internal/store"
	"github.com/comms-broker/gm-runner/internal/testdb"
)

type world struct {
	a1, a2, b1 *testdb.Account
	f1, f2, g1 *fixture
}

func newWorld(t *testing.T) *world {
	t.Helper()
	a1 := testdb.NewAccount(t)
	a2 := testdb.NewAccount(t, testdb.Options{TenantID: a1.TenantID})
	b1 := testdb.NewAccount(t)
	w := &world{a1: a1, a2: a2, b1: b1}
	w.f1, w.f2, w.g1 = newFixture(t, a1, sharedKey), newFixture(t, a2, sharedKey), newFixture(t, b1, sharedKey)
	ctx := ctxT(t)
	for _, f := range []*fixture{w.f1, w.f2, w.g1} {
		if err := f.kv.Put(ctx, "sessions", []byte("same-name"), []byte("value of "+f.acc.AccountID)); err != nil {
			t.Fatal(err)
		}
		if err := f.store.AppendInbox(ctx, f.sealEvent(t, f.acc.AccountID)); err != nil {
			t.Fatal(err)
		}
	}
	return w
}

func TestIsolationThroughTheStore(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	ctx := ctxT(t)
	for _, f := range []*fixture{w.f1, w.f2, w.g1} {
		got, ok, err := f.kv.Get(ctx, "sessions", []byte("same-name"))
		if err != nil || !ok || string(got) != "value of "+f.acc.AccountID {
			t.Fatalf("%v: wrong value", err)
		}
		n := 0
		if err := f.kv.Scan(ctx, "sessions", func(_, _ []byte) error { n++; return nil }); err != nil || n != 1 {
			t.Fatalf("scan saw %d rows: %v", n, err)
		}
		if b, err := f.store.InboxBacklog(ctx); err != nil || b != 1 {
			t.Fatalf("backlog %d: %v", b, err)
		}
		a, err := f.store.Account(ctx)
		if err != nil || a.ID != f.acc.AccountID {
			t.Fatalf("account: %v", err)
		}
	}
	if err := w.f1.kv.DeleteAll(ctx); err != nil {
		t.Fatal(err)
	}
	for _, f := range []*fixture{w.f2, w.g1} {
		if _, ok, err := f.kv.Get(ctx, "sessions", []byte("same-name")); err != nil || !ok {
			t.Fatal("DeleteAll reached another account")
		}
	}
}

func TestIsolationWithMismatchedIDs(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	ctx := ctxT(t)
	cases := []struct {
		name            string
		tenant, account string
	}{
		{"own account under another tenant", w.b1.TenantID, w.a1.AccountID},
		{"another tenant's account under own tenant", w.a1.TenantID, w.b1.AccountID},
		{"unknown account", w.a1.TenantID, testdb.NewAccountID(t)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := openFixture(t, w.a1, c.tenant, c.account, sharedKey)
			if _, err := f.store.Account(ctx); !errors.Is(err, store.ErrAccountNotFound) {
				t.Fatalf("account: %v", err)
			}
			if _, ok, err := f.kv.Get(ctx, "sessions", []byte("same-name")); err != nil || ok {
				t.Fatalf("get: ok=%v err=%v", ok, err)
			}
			if err := f.kv.Scan(ctx, "sessions", func(_, _ []byte) error { return errors.New("row visible") }); err != nil {
				t.Fatal(err)
			}
			if err := f.kv.Put(ctx, "sessions", []byte("intruder"), []byte("x")); err == nil {
				t.Fatal("put succeeded")
			}
			if err := f.store.AppendInbox(ctx, f.sealEvent(t, "intruder")); err == nil {
				t.Fatal("inbox insert succeeded")
			}
			if n, err := f.store.InboxBacklog(ctx); err != nil || n != 0 {
				t.Fatalf("backlog %d %v", n, err)
			}
			if err := f.kv.DeleteAll(ctx); err != nil {
				t.Fatal(err)
			}
			if err := f.kv.Delete(ctx, "sessions", []byte("same-name")); err != nil {
				t.Fatal(err)
			}
		})
	}
	var rows, inbox int
	if err := w.a1.Superuser.QueryRow(ctx, "SELECT (SELECT count(*) FROM device_store WHERE account_id IN ($1, $2, $3)), (SELECT count(*) FROM inbox WHERE account_id IN ($1, $2, $3))",
		w.a1.AccountID, w.a2.AccountID, w.b1.AccountID).Scan(&rows, &inbox); err != nil {
		t.Fatal(err)
	}
	if rows != 3 || inbox != 3 {
		t.Fatalf("device_store %d rows, inbox %d rows, want 3 and 3", rows, inbox)
	}
}

func TestIsolationInRawSQL(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	ctx := ctxT(t)
	conn := runnerConn(t, w.a1)
	t1, a1 := w.a1.TenantID, w.a1.AccountID
	others := []string{w.a2.AccountID, w.b1.AccountID}
	for _, other := range others {
		for _, q := range []string{
			"SELECT count(*) FROM device_store WHERE account_id = $1",
			"SELECT count(*) FROM accounts WHERE id = $1",
			"SELECT inbox_backlog($1)",
		} {
			if n := countAsRunner(t, conn, t1, a1, q, other); n != 0 {
				t.Errorf("%s for another account: %d", q, n)
			}
		}
		for _, q := range []string{
			"UPDATE device_store SET updated_at = now() WHERE account_id = $1",
			"DELETE FROM device_store WHERE account_id = $1",
		} {
			tag, err := asRunner(ctx, conn, t1, a1, q, other)
			if err != nil || tag.RowsAffected() != 0 {
				t.Errorf("%s for another account: %d rows, %v", q, tag.RowsAffected(), err)
			}
		}
	}
	if n := countAsRunner(t, conn, t1, a1, "SELECT count(*) FROM device_store"); n != 1 {
		t.Errorf("sees %d device_store rows", n)
	}
	if n := countAsRunner(t, conn, t1, a1, "SELECT count(*) FROM accounts"); n != 1 {
		t.Errorf("sees %d accounts", n)
	}
	if n := countAsRunner(t, conn, t1, a1, "SELECT inbox_backlog($1)", a1); n != 1 {
		t.Errorf("own backlog %d", n)
	}
	payload := make([]byte, 40)
	key := bytes.Repeat([]byte{1}, 32)
	writes := []struct {
		sql  string
		args []any
	}{
		{"INSERT INTO inbox (tenant_id, account_id, payload) VALUES ($1, $2, $3)", []any{t1, w.a2.AccountID, payload}},
		{"INSERT INTO inbox (tenant_id, account_id, payload) VALUES ($1, $2, $3)", []any{w.b1.TenantID, w.b1.AccountID, payload}},
		{"INSERT INTO inbox (tenant_id, account_id, payload) VALUES ($1, $2, $3)", []any{w.b1.TenantID, a1, payload}},
		{"INSERT INTO device_store (tenant_id, account_id, bucket, key, value) VALUES ($1, $2, 'b', $3, $4)", []any{t1, w.a2.AccountID, key, payload}},
		{"INSERT INTO device_store (tenant_id, account_id, bucket, key, value) VALUES ($1, $2, 'b', $3, $4)", []any{w.b1.TenantID, w.b1.AccountID, key, payload}},
		{"UPDATE device_store SET account_id = $1 WHERE account_id = $2", []any{w.a2.AccountID, a1}},
	}
	for _, wr := range writes {
		if _, err := asRunner(ctx, conn, t1, a1, wr.sql, wr.args...); sqlState(err) != "42501" {
			t.Errorf("%s %v: got %v, want a row-level security violation", wr.sql, wr.args[:2], err)
		}
	}
}

func TestConnectionWithoutSettingsSeesNothing(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	ctx := ctxT(t)
	conn := runnerConn(t, w.a1)
	for _, q := range []string{
		"SELECT count(*) FROM device_store",
		"SELECT count(*) FROM accounts",
	} {
		if n := countAsRunner(t, conn, "", "", q); n != 0 {
			t.Errorf("%s without settings: %d", q, n)
		}
	}
	if n := countAsRunner(t, conn, "", "", "SELECT inbox_backlog($1)", w.a1.AccountID); n != 0 {
		t.Errorf("backlog without settings: %d", n)
	}
	if n := countAsRunner(t, conn, w.a1.TenantID, "", "SELECT count(*) FROM device_store"); n != 0 {
		t.Errorf("tenant-only settings see %d rows", n)
	}
	payload := make([]byte, 40)
	for _, wr := range []struct {
		sql  string
		args []any
	}{
		{"INSERT INTO inbox (tenant_id, account_id, payload) VALUES ($1, $2, $3)", []any{w.a1.TenantID, w.a1.AccountID, payload}},
		{"INSERT INTO device_store (tenant_id, account_id, bucket, key, value) VALUES ($1, $2, 'b', $3, $4)", []any{w.a1.TenantID, w.a1.AccountID, bytes.Repeat([]byte{2}, 32), payload}},
	} {
		if _, err := asRunner(ctx, conn, "", "", wr.sql, wr.args...); sqlState(err) != "42501" {
			t.Errorf("%s without settings: %v", wr.sql, err)
		}
	}
	for _, q := range []string{"UPDATE device_store SET updated_at = now()", "DELETE FROM device_store"} {
		if tag, err := asRunner(ctx, conn, "", "", q); err != nil || tag.RowsAffected() != 0 {
			t.Errorf("%s without settings: %d rows %v", q, tag.RowsAffected(), err)
		}
	}
}

func TestSettingsDoNotOutliveTheTransaction(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	ctx := ctxT(t)
	conn := runnerConn(t, w.a1)
	var tenant, account *string
	b := conn.SendBatch(ctx, batchWithSettings(w.a1.TenantID, w.a1.AccountID))
	if _, err := b.Exec(); err != nil {
		t.Fatal(err)
	}
	if err := b.QueryRow().Scan(&tenant, &account); err != nil || tenant == nil || *account != w.a1.AccountID {
		t.Fatalf("settings not visible inside the batch: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, "SELECT app_tenant_id(), app_account_id()").Scan(&tenant, &account); err != nil {
		t.Fatal(err)
	}
	if tenant != nil || account != nil {
		t.Fatal("settings leaked out of the batch")
	}
}

func TestStatementsOutsideTheGrantsFail(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	ctx := ctxT(t)
	conn := runnerConn(t, w.a1)
	t1, a1 := w.a1.TenantID, w.a1.AccountID
	payload := make([]byte, 40)
	for _, c := range []struct {
		sql  string
		args []any
	}{
		{"SELECT count(*) FROM inbox", nil},
		{"SELECT payload FROM inbox", nil},
		{"INSERT INTO inbox (tenant_id, account_id, payload) VALUES ($1, $2, $3) RETURNING seq", []any{t1, a1, payload}},
		{"INSERT INTO inbox (tenant_id, account_id, payload, attempts) VALUES ($1, $2, $3, 0)", []any{t1, a1, payload}},
		{"INSERT INTO inbox (tenant_id, account_id, payload, quarantined) VALUES ($1, $2, $3, true)", []any{t1, a1, payload}},
		{"UPDATE inbox SET attempts = attempts + 1", nil},
		{"UPDATE inbox SET quarantined = true", nil},
		{"DELETE FROM inbox", nil},
		{"TRUNCATE inbox", nil},
		{"UPDATE accounts SET sandbox = true", nil},
		{"UPDATE accounts SET expected_number = '1'", nil},
		{"INSERT INTO accounts (id, tenant_id, channel, expected_number, wrapped_key) VALUES ($1, $2, 'gm', '1', '\\x00')", []any{testdb.NewAccountID(t), t1}},
		{"DELETE FROM accounts", nil},
		{"TRUNCATE device_store", nil},
		{"CREATE TABLE intruder (x int)", nil},
		{"SELECT set_config('session_replication_role', 'replica', true)", nil},
	} {
		if _, err := asRunner(ctx, conn, t1, a1, c.sql, c.args...); sqlState(err) != "42501" {
			t.Errorf("%s: got %v, want insufficient_privilege", c.sql, err)
		}
	}
	if _, err := asRunner(ctx, conn, t1, a1, "INSERT INTO inbox (tenant_id, account_id, payload) VALUES ($1, $2, $3)", t1, a1, payload); err != nil {
		t.Fatalf("the granted insert fails: %v", err)
	}
	if _, err := asRunner(ctx, conn, t1, a1, "INSERT INTO inbox (tenant_id, account_id, payload) VALUES ($1, $2, $3)", t1, a1, payload[:32]); sqlState(err) != "23514" {
		t.Fatalf("short payload: %v", err)
	}
}

func batchWithSettings(tenantID, accountID string) *pgx.Batch {
	b := &pgx.Batch{}
	b.Queue(setConfigSQL, tenantID, accountID)
	b.Queue("SELECT app_tenant_id(), app_account_id()")
	return b
}
