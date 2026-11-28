package store_test

import (
	"bytes"
	"errors"
	"reflect"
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
		{"another account of the same tenant", w.a2.TenantID, w.a2.AccountID},
		{"another tenant's account under its tenant", w.b1.TenantID, w.b1.AccountID},
		{"unknown account", w.a1.TenantID, testdb.NewAccountID(t)},
	}
	before := deviceRows(t, w)
	w.f1.store.Close()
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
			own := int64(0)
			if c.account == w.a1.AccountID {
				own = 1
			}
			if n, err := f.store.InboxBacklog(ctx); err != nil || (n != 0 && n != own) {
				t.Fatalf("backlog %d %v", n, err)
			}
			if err := f.kv.DeleteAll(ctx); err != nil {
				t.Fatal(err)
			}
			if err := f.kv.Delete(ctx, "sessions", []byte("same-name")); err != nil {
				t.Fatal(err)
			}
			saw := false
			if err := f.kv.Update(ctx, "sessions", []byte("same-name"), func(_ []byte, ok bool) ([]byte, error) {
				saw = saw || ok
				return []byte("overwritten"), nil
			}); err == nil || saw {
				t.Fatalf("update: saw a row=%v err=%v", saw, err)
			}
			if _, ok, err := f.kv.Session().Load(ctx); err != nil || ok {
				t.Fatalf("session load: ok=%v err=%v", ok, err)
			}
			if err := f.kv.Session().Save(ctx, []byte("blob")); err == nil {
				t.Fatal("session save succeeded")
			}
			if err := f.kv.State().Update(ctx, "name", func(_ []byte, ok bool) ([]byte, error) {
				saw = saw || ok
				return []byte("v"), nil
			}); err == nil || saw {
				t.Fatalf("state update: saw a row=%v err=%v", saw, err)
			}
			if prev, _, err := f.kv.DirectChats().Swap(ctx, "participant", "conversation"); err == nil || prev != "" {
				t.Fatalf("swap: previous %q err=%v", prev, err)
			}
		})
	}
	if after := deviceRows(t, w); !reflect.DeepEqual(before, after) {
		t.Fatal("an operation with mismatched ids changed device_store rows")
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

func deviceRows(t *testing.T, w *world) [][]byte {
	t.Helper()
	rows, err := w.a1.Superuser.Query(ctxT(t), "SELECT account_id || bucket || encode(key, 'hex') || encode(value, 'hex') || updated_at::text FROM device_store WHERE account_id IN ($1, $2, $3) ORDER BY 1",
		w.a1.AccountID, w.a2.AccountID, w.b1.AccountID)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		t.Fatal(err)
	}
	return got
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

func TestSettingsGrantNothingBeyondTheLogin(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	ctx := ctxT(t)
	conn := runnerConn(t, w.a1)
	own := w.a1.AccountID
	for _, settings := range [][2]string{
		{"", ""},
		{w.a1.TenantID, ""},
		{w.a2.TenantID, w.a2.AccountID},
		{w.b1.TenantID, w.b1.AccountID},
	} {
		tenant, account := settings[0], settings[1]
		for _, q := range []string{
			"SELECT count(*) FROM device_store WHERE account_id <> $1",
			"SELECT count(*) FROM accounts WHERE id <> $1",
		} {
			if n := countAsRunner(t, conn, tenant, account, q, own); n != 0 {
				t.Errorf("%s with settings %v: %d", q, settings, n)
			}
		}
		for _, other := range []string{w.a2.AccountID, w.b1.AccountID} {
			if n := countAsRunner(t, conn, tenant, account, "SELECT inbox_backlog($1)", other); n != 0 {
				t.Errorf("backlog of another account with settings %v: %d", settings, n)
			}
		}
		payload := make([]byte, 40)
		for _, target := range []*testdb.Account{w.a2, w.b1} {
			for _, wr := range []struct {
				sql  string
				args []any
			}{
				{"INSERT INTO inbox (tenant_id, account_id, payload) VALUES ($1, $2, $3)", []any{target.TenantID, target.AccountID, payload}},
				{"INSERT INTO device_store (tenant_id, account_id, bucket, key, value) VALUES ($1, $2, 'b', $3, $4)", []any{target.TenantID, target.AccountID, bytes.Repeat([]byte{2}, 32), payload}},
			} {
				if _, err := asRunner(ctx, conn, tenant, account, wr.sql, wr.args...); sqlState(err) != "42501" {
					t.Errorf("%s for another account with settings %v: %v", wr.sql, settings, err)
				}
			}
		}
		for _, q := range []string{"UPDATE device_store SET updated_at = now() WHERE account_id <> $1", "DELETE FROM device_store WHERE account_id <> $1"} {
			if tag, err := asRunner(ctx, conn, tenant, account, q, own); err != nil || tag.RowsAffected() != 0 {
				t.Errorf("%s with settings %v: %d rows %v", q, settings, tag.RowsAffected(), err)
			}
		}
	}
	var rows int
	if err := w.a1.Superuser.QueryRow(ctx, "SELECT count(*) FROM device_store WHERE account_id IN ($1, $2)", w.a2.AccountID, w.b1.AccountID).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 2 {
		t.Fatalf("other accounts hold %d rows, want 2", rows)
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
		{"SELECT pg_advisory_xact_lock(1)", nil},
		{"SELECT pg_try_advisory_lock(1)", nil},
		{"SELECT pg_notify('runner', 'x')", nil},
		{"SELECT count(*) FROM runner_leases", nil},
		{"SELECT count(*) FROM runner_logins", nil},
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
