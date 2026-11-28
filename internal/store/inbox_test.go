package store_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/store"
	"github.com/comms-broker/gm-runner/internal/testdb"
)

func TestAppendInbox(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	for i := range 5 {
		if err := f.store.AppendInbox(ctx, f.sealEvent(t, fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.inboxEvents(t); fmt.Sprint(got) != "[0 1 2 3 4]" {
		t.Fatalf("inbox %q", got)
	}
	var tenant string
	var attempts int
	var quarantined bool
	if err := acc.Superuser.QueryRow(ctx, "SELECT tenant_id, attempts, quarantined FROM inbox WHERE account_id = $1 LIMIT 1", acc.AccountID).Scan(&tenant, &attempts, &quarantined); err != nil {
		t.Fatal(err)
	}
	if tenant != acc.TenantID || attempts != 0 || quarantined {
		t.Fatal("inbox row has unexpected columns")
	}
	if n, err := f.store.InboxBacklog(ctx); err != nil || n != 5 {
		t.Fatalf("backlog %d %v", n, err)
	}
}

func TestAppendInboxRejectsUnsealedPayloads(t *testing.T) {
	t.Parallel()
	f := newFixture(t, testdb.NewAccount(t), sharedKey)
	ctx := ctxT(t)
	good := f.sealEvent(t, "x")
	bad := [][]byte{nil, good[:32], append([]byte{2}, good[1:]...)}
	for i, p := range bad {
		if err := f.store.AppendInbox(ctx, p); !errors.Is(err, store.ErrInvalidPayload) {
			t.Errorf("%d: %v", i, err)
		}
	}
}

func TestAppendInboxKeepsCallOrder(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	const n = 20
	unlock := store.InboxLock(f.store)
	errs := make(chan error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { errs <- f.store.AppendInbox(ctx, f.sealEvent(t, fmt.Sprintf("%02d", i))) })
		deadline := time.Now().Add(10 * time.Second)
		for store.InboxWaiting(f.store) != i+1 {
			if time.Now().After(deadline) {
				t.Fatal("caller never queued")
			}
			time.Sleep(time.Millisecond)
		}
	}
	unlock()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	got := f.inboxEvents(t)
	for i, e := range got {
		if e != fmt.Sprintf("%02d", i) {
			t.Fatalf("row %d is %q: not in call order (%q)", i, e, got)
		}
	}
	if len(got) != n {
		t.Fatalf("%d rows", len(got))
	}
}

func TestAppendInboxConcurrentCallers(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	const callers, each = 8, 25
	var wg sync.WaitGroup
	for c := range callers {
		wg.Go(func() {
			for i := range each {
				if err := f.store.AppendInbox(ctx, f.sealEvent(t, fmt.Sprintf("%d/%03d", c, i))); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	got := f.inboxEvents(t)
	if len(got) != callers*each {
		t.Fatalf("%d rows", len(got))
	}
	last := map[int]int{}
	for _, e := range got {
		var c, i int
		if _, err := fmt.Sscanf(e, "%d/%d", &c, &i); err != nil {
			t.Fatal(err)
		}
		if prev, ok := last[c]; ok && i != prev+1 {
			t.Fatalf("caller %d: row %d after %d", c, i, prev)
		}
		last[c] = i
	}
}

func fillInbox(t *testing.T, acc *testdb.Account, n int) {
	t.Helper()
	ctx := ctxT(t)
	tx, err := acc.Superuser.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "SET LOCAL session_replication_role = replica"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO inbox (tenant_id, account_id, payload) SELECT $1, $2, $3 FROM generate_series(1, $4)",
		acc.TenantID, acc.AccountID, make([]byte, 40), n); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestInboxCap(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	neighbour := testdb.NewAccount(t, testdb.Options{TenantID: acc.TenantID})
	f, g := newFixture(t, acc, sharedKey), newFixture(t, neighbour, sharedKey)
	ctx := ctxT(t)
	fillInbox(t, acc, 4998)
	for i := range 2 {
		if err := f.store.AppendInbox(ctx, f.sealEvent(t, fmt.Sprint(i))); err != nil {
			t.Fatalf("row %d: %v", 4999+i, err)
		}
	}
	if n, err := f.store.InboxBacklog(ctx); err != nil || n != 5000 {
		t.Fatalf("backlog %d %v", n, err)
	}
	for range 3 {
		if err := f.store.AppendInbox(ctx, f.sealEvent(t, "over")); !errors.Is(err, store.ErrBacklogFull) {
			t.Fatalf("row 5001: %v", err)
		}
	}
	if err := g.store.AppendInbox(ctx, g.sealEvent(t, "neighbour")); err != nil {
		t.Fatalf("another account is capped too: %v", err)
	}
	if _, err := acc.Superuser.Exec(ctx, "UPDATE inbox SET quarantined = true WHERE seq = (SELECT min(seq) FROM inbox WHERE account_id = $1)", acc.AccountID); err != nil {
		t.Fatal(err)
	}
	if err := f.store.AppendInbox(ctx, f.sealEvent(t, "after quarantine")); err != nil {
		t.Fatalf("after quarantine: %v", err)
	}
	if err := f.store.AppendInbox(ctx, f.sealEvent(t, "over")); !errors.Is(err, store.ErrBacklogFull) {
		t.Fatalf("cap after quarantine: %v", err)
	}
	if _, err := acc.Superuser.Exec(ctx, "DELETE FROM inbox WHERE seq IN (SELECT seq FROM inbox WHERE account_id = $1 AND NOT quarantined ORDER BY seq LIMIT 10)", acc.AccountID); err != nil {
		t.Fatal(err)
	}
	for i := range 10 {
		if err := f.store.AppendInbox(ctx, f.sealEvent(t, fmt.Sprint("recovered ", i))); err != nil {
			t.Fatalf("after delete %d: %v", i, err)
		}
	}
	if n, err := f.store.InboxBacklog(ctx); err != nil || n != 5000 {
		t.Fatalf("backlog %d %v", n, err)
	}
}

func TestInboxBacklogScope(t *testing.T) {
	t.Parallel()
	a := testdb.NewAccount(t)
	b := testdb.NewAccount(t, testdb.Options{TenantID: a.TenantID})
	fa, fb := newFixture(t, a, sharedKey), newFixture(t, b, sharedKey)
	ctx := ctxT(t)
	for range 3 {
		if err := fa.store.AppendInbox(ctx, fa.sealEvent(t, "a")); err != nil {
			t.Fatal(err)
		}
	}
	if err := fb.store.AppendInbox(ctx, fb.sealEvent(t, "b")); err != nil {
		t.Fatal(err)
	}
	if n, _ := fa.store.InboxBacklog(ctx); n != 3 {
		t.Fatalf("a backlog %d", n)
	}
	if n, _ := fb.store.InboxBacklog(ctx); n != 1 {
		t.Fatalf("b backlog %d", n)
	}
}

func terminateInbox(t *testing.T, acc *testdb.Account, pid uint32) {
	t.Helper()
	ctx := ctxT(t)
	var ok bool
	if err := acc.Superuser.QueryRow(ctx, "SELECT pg_terminate_backend($1, 10000)", int32(pid)).Scan(&ok); err != nil || !ok {
		t.Fatalf("terminate: %v %v", ok, err)
	}
}

func TestInboxRecoversFromTerminatedBackend(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	if err := f.store.AppendInbox(ctx, f.sealEvent(t, "first")); err != nil {
		t.Fatal(err)
	}
	var appName string
	pid := store.InboxPID(f.store)
	if err := acc.Superuser.QueryRow(ctx, "SELECT application_name FROM pg_stat_activity WHERE pid = $1", int32(pid)).Scan(&appName); err != nil {
		t.Fatal(err)
	}
	if appName != store.InboxApplicationName {
		t.Fatalf("inbox connection is %q", appName)
	}
	for round := range 3 {
		old := store.InboxPID(f.store)
		terminateInbox(t, acc, old)
		if err := f.store.AppendInbox(ctx, f.sealEvent(t, fmt.Sprint("after ", round))); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		if now := store.InboxPID(f.store); now == old || now == 0 {
			t.Fatal("inbox did not reconnect")
		}
	}
	got := f.inboxEvents(t)
	if fmt.Sprint(got) != "[first after 0 after 1 after 2]" {
		t.Fatalf("inbox %q", got)
	}
}

func TestInboxCancelledWhileQueued(t *testing.T) {
	t.Parallel()
	f := newFixture(t, testdb.NewAccount(t), sharedKey)
	ctx := ctxT(t)
	unlock := store.InboxLock(f.store)
	short, cancel := context.WithCancel(ctx)
	errc := make(chan error, 1)
	go func() { errc <- f.store.AppendInbox(short, f.sealEvent(t, "cancelled")) }()
	for store.InboxWaiting(f.store) != 1 {
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if store.InboxWaiting(f.store) != 0 {
		t.Fatal("cancelled caller still queued")
	}
	unlock()
	if err := f.store.AppendInbox(ctx, f.sealEvent(t, "next")); err != nil {
		t.Fatal(err)
	}
	if got := f.inboxEvents(t); fmt.Sprint(got) != "[next]" {
		t.Fatalf("inbox %q", got)
	}
}

func TestInboxCancelledMidStatement(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	if err := f.store.AppendInbox(ctx, f.sealEvent(t, "warm")); err != nil {
		t.Fatal(err)
	}
	old := store.InboxPID(f.store)
	release := blockInbox(t, acc)
	short, cancel := context.WithCancel(ctx)
	errc := make(chan error, 1)
	go func() { errc <- f.store.AppendInbox(short, f.sealEvent(t, "cancelled")) }()
	waitForLockWait(t, acc)
	cancel()
	if err := <-errc; err == nil {
		t.Fatal("cancelled append succeeded")
	}
	if pid := store.InboxPID(f.store); pid != 0 {
		t.Fatal("a half-used connection was kept")
	}
	release()
	if err := f.store.AppendInbox(ctx, f.sealEvent(t, "next")); err != nil {
		t.Fatal(err)
	}
	if store.InboxPID(f.store) == old {
		t.Fatal("reused the cancelled connection")
	}
	if got := f.inboxEvents(t); fmt.Sprint(got) != "[warm next]" {
		t.Fatalf("inbox %q", got)
	}
}

func TestInboxReportsConnectFailure(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	if _, err := acc.Superuser.Exec(ctx, fmt.Sprintf("ALTER ROLE %q NOLOGIN", acc.Role)); err != nil {
		t.Fatal(err)
	}
	if err := f.store.AppendInbox(ctx, f.sealEvent(t, "x")); err == nil {
		t.Fatal("append without a connection succeeded")
	}
	if _, err := acc.Superuser.Exec(ctx, fmt.Sprintf("ALTER ROLE %q LOGIN", acc.Role)); err != nil {
		t.Fatal(err)
	}
	if err := f.store.AppendInbox(ctx, f.sealEvent(t, "y")); err != nil {
		t.Fatal(err)
	}
}
