package testdb

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestMain(m *testing.M) { Main(m) }

func TestNewAccount(t *testing.T) {
	t.Parallel()
	a := NewAccount(t)
	ctx := context.Background()
	if !strings.HasPrefix(a.TenantID, "ten_") || len(a.TenantID) != 20 || !strings.HasPrefix(a.AccountID, "acc_") || len(a.AccountID) != 20 {
		t.Fatalf("malformed ids %q %q", a.TenantID, a.AccountID)
	}
	var channel, number string
	if err := a.Superuser.QueryRow(ctx, "SELECT channel, expected_number FROM accounts WHERE id = $1 AND tenant_id = $2", a.AccountID, a.TenantID).Scan(&channel, &number); err != nil {
		t.Fatal(err)
	}
	if channel != DefaultChannel || number != DefaultNumber {
		t.Fatal("default seed wrote unexpected values")
	}
	conn, err := pgx.Connect(ctx, a.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	var user string
	var super, bypass, member bool
	if err := conn.QueryRow(ctx, `SELECT current_user, r.rolsuper, r.rolbypassrls, pg_has_role(current_user, 'cb_runner', 'USAGE')
		FROM pg_roles r WHERE r.rolname = current_user`).Scan(&user, &super, &bypass, &member); err != nil {
		t.Fatal(err)
	}
	if user != a.Role || super || bypass || !member {
		t.Fatalf("runner role: user=%s super=%v bypass=%v member=%v", user, super, bypass, member)
	}
}

func TestNewAccountSharesTenant(t *testing.T) {
	t.Parallel()
	a := NewAccount(t)
	b := NewAccount(t, Options{TenantID: a.TenantID})
	if b.TenantID != a.TenantID || b.AccountID == a.AccountID || b.Role == a.Role {
		t.Fatal("second account must share the tenant only")
	}
}

func TestCustomSeed(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	a := NewAccount(t, Options{Seed: func(ctx context.Context, su *pgx.Conn, tenantID, accountID string) error {
		calls.Add(1)
		_, err := su.Exec(ctx, "INSERT INTO accounts (id, tenant_id, channel, expected_number, wrapped_key, sandbox) VALUES ($1, $2, 'gm', '15550109999', '\\x00', true)", accountID, tenantID)
		return err
	}})
	var sandbox bool
	if err := a.Superuser.QueryRow(context.Background(), "SELECT sandbox FROM accounts WHERE id = $1", a.AccountID).Scan(&sandbox); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || !sandbox {
		t.Fatal("custom seed not used")
	}
}

func TestSchemaFacts(t *testing.T) {
	t.Parallel()
	a := NewAccount(t)
	ctx := context.Background()
	var rls int
	if err := a.Superuser.QueryRow(ctx, "SELECT count(*) FROM pg_class WHERE relname IN ('accounts', 'inbox', 'device_store') AND relrowsecurity").Scan(&rls); err != nil {
		t.Fatal(err)
	}
	if rls != 3 {
		t.Fatalf("row-level security on %d tables", rls)
	}
	checks := []struct {
		query string
		want  bool
	}{
		{"SELECT has_column_privilege('cb_runner', 'accounts', 'wrapped_key', 'SELECT')", true},
		{"SELECT has_table_privilege('cb_runner', 'accounts', 'UPDATE')", false},
		{"SELECT has_table_privilege('cb_runner', 'accounts', 'INSERT')", false},
		{"SELECT has_column_privilege('cb_runner', 'inbox', 'payload', 'INSERT')", true},
		{"SELECT has_column_privilege('cb_runner', 'inbox', 'seq', 'SELECT')", false},
		{"SELECT has_column_privilege('cb_runner', 'inbox', 'attempts', 'INSERT')", false},
		{"SELECT has_table_privilege('cb_runner', 'inbox', 'DELETE')", false},
		{"SELECT has_table_privilege('cb_runner', 'device_store', 'SELECT, INSERT, UPDATE, DELETE')", true},
		{"SELECT has_table_privilege('cb_runner', 'device_store', 'TRUNCATE')", false},
		{"SELECT has_function_privilege('cb_runner', 'inbox_backlog(text)', 'EXECUTE')", true},
		{"SELECT prosecdef FROM pg_proc WHERE proname = 'inbox_backlog'", true},
	}
	for _, c := range checks {
		var got bool
		if err := a.Superuser.QueryRow(ctx, c.query).Scan(&got); err != nil {
			t.Fatalf("%s: %v", c.query, err)
		}
		if got != c.want {
			t.Errorf("%s = %v", c.query, got)
		}
	}
}

func TestParseGoose(t *testing.T) {
	m, err := parseGoose("x.sql", `-- +goose Up
-- comment only
CREATE TABLE a (x int); -- done;
CREATE TABLE b (
  y text DEFAULT ';'
);
-- +goose StatementBegin
DO $$ BEGIN
  PERFORM 1;
END $$;
-- +goose StatementEnd
-- +goose Down
DROP TABLE a;
`)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"CREATE TABLE a (x int); -- done;",
		"CREATE TABLE b (\n  y text DEFAULT ';'\n);",
		"DO $$ BEGIN\n  PERFORM 1;\nEND $$;",
	}
	if !reflect.DeepEqual(m.statements, want) || m.noTransaction {
		t.Fatalf("got %q", m.statements)
	}
}

func TestParseGooseErrors(t *testing.T) {
	cases := map[string]string{
		"no up":           "CREATE TABLE a (x int);\n",
		"two ups":         "-- +goose Up\n-- +goose Up\n",
		"open block":      "-- +goose Up\n-- +goose StatementBegin\nSELECT 1;\n",
		"stray end":       "-- +goose Up\n-- +goose StatementEnd\n",
		"no semicolon":    "-- +goose Up\nSELECT 1\n",
		"unknown":         "-- +goose Up\n-- +goose ENVSUB ON\n",
		"down in a block": "-- +goose Up\n-- +goose StatementBegin\n-- +goose Down\n",
	}
	for name, src := range cases {
		if _, err := parseGoose(name, src); err == nil {
			t.Errorf("%s: parsed", name)
		}
	}
}

func TestApplyGooseDirectory(t *testing.T) {
	t.Parallel()
	c := get(t)
	ctx := context.Background()
	super, err := pgx.Connect(ctx, c.superDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close(ctx)
	h, err := randomHex(6)
	if err != nil {
		t.Fatal(err)
	}
	db := "goose_" + h
	if _, err := super.Exec(ctx, "CREATE DATABASE "+db); err != nil {
		t.Fatal(err)
	}
	cfg, err := pgx.ParseConfig(c.superDSN)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Database = db
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	ms, err := loadMigrations("testdata/goose")
	if err != nil {
		t.Fatal(err)
	}
	if len(ms) != 2 || ms[0].name != "00001_tables.sql" || !ms[1].noTransaction {
		t.Fatalf("unexpected migrations %+v", ms)
	}
	if err := applyMigrations(ctx, conn, ms); err != nil {
		t.Fatal(err)
	}
	var n int64
	var idx bool
	if err := conn.QueryRow(ctx, "SELECT widget_count(), EXISTS (SELECT FROM pg_indexes WHERE indexname = 'widgets_note')").Scan(&n, &idx); err != nil {
		t.Fatal(err)
	}
	if n != 1 || !idx {
		t.Fatalf("count %d index %v", n, idx)
	}
}

func TestApplyRollsBackFailedMigration(t *testing.T) {
	t.Parallel()
	c := get(t)
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, c.superDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	h, err := randomHex(6)
	if err != nil {
		t.Fatal(err)
	}
	table := "half_" + h
	m := migration{name: "bad.sql", statements: []string{
		fmt.Sprintf("CREATE TABLE %s (x int);", table),
		"SELECT 1/0;",
	}}
	err = applyMigrations(ctx, conn, []migration{m})
	if err == nil || !strings.Contains(err.Error(), "bad.sql") {
		t.Fatalf("got %v", err)
	}
	var exists bool
	if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT FROM pg_class WHERE relname = $1)", table).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatal("failed migration left a table behind")
	}
}

func TestLoadMigrationsErrors(t *testing.T) {
	if _, err := loadMigrations(t.TempDir()); err == nil {
		t.Fatal("empty directory accepted")
	}
	if _, err := loadMigrations("testdata/missing"); err == nil {
		t.Fatal("missing directory accepted")
	}
}
