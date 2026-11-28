package store_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/comms-broker/gm-runner/internal/keys"
	"github.com/comms-broker/gm-runner/internal/store"
	"github.com/comms-broker/gm-runner/internal/testdb"
)

const (
	instanceA = "0123456789abcdef0123456789abcdef"
	instanceB = "fedcba9876543210fedcba9876543210"
)

func TestLease(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	a, b := newFixture(t, acc, sharedKey), newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	for range 3 {
		if epoch, err := a.store.Lease(ctx, instanceA); err != nil || epoch != 1 {
			t.Fatalf("lease: %d %v", epoch, err)
		}
	}
	if _, err := b.store.Lease(ctx, instanceB); !errors.Is(err, store.ErrLeaseHeld) {
		t.Fatalf("second instance: %v", err)
	}
	if store.Transient(store.ErrLeaseHeld) {
		t.Fatal("a held lease is not a transient database error")
	}
	if err := a.store.Release(ctx, instanceA); err != nil {
		t.Fatal(err)
	}
	if err := a.store.Release(ctx, instanceA); err != nil {
		t.Fatalf("second release: %v", err)
	}
	if epoch, err := b.store.Lease(ctx, instanceB); err != nil || epoch != 2 {
		t.Fatalf("lease after release: %d %v", epoch, err)
	}
	if _, err := a.store.Lease(ctx, instanceA); !errors.Is(err, store.ErrLeaseHeld) {
		t.Fatalf("released instance: %v", err)
	}
	if _, err := acc.Superuser.Exec(ctx, "UPDATE runner_leases SET renewed_at = now() - interval '31 seconds' WHERE account_id = $1", acc.AccountID); err != nil {
		t.Fatal(err)
	}
	if epoch, err := a.store.Lease(ctx, instanceA); err != nil || epoch != 3 {
		t.Fatalf("lease after expiry: %d %v", epoch, err)
	}
	for _, bad := range []string{"", "0123", strings.ToUpper(instanceA), instanceA + "x", strings.Repeat("a", 65)} {
		if _, err := a.store.Lease(ctx, bad); !errors.Is(err, store.ErrInvalidInstance) {
			t.Errorf("lease %q: %v", bad, err)
		}
		if err := a.store.Release(ctx, bad); !errors.Is(err, store.ErrInvalidInstance) {
			t.Errorf("release %q: %v", bad, err)
		}
	}
	var app string
	if err := acc.Superuser.QueryRow(ctx, "SELECT application_name FROM pg_stat_activity WHERE pid = $1", int32(store.AuxPID(a.store))).Scan(&app); err != nil {
		t.Fatal(err)
	}
	if app != store.AuxApplicationName {
		t.Fatalf("lease ran on %q", app)
	}
}

func TestLeaseIsolation(t *testing.T) {
	t.Parallel()
	a := testdb.NewAccount(t)
	b := testdb.NewAccount(t, testdb.Options{TenantID: a.TenantID})
	fa, fb := newFixture(t, a, sharedKey), newFixture(t, b, sharedKey)
	ctx := ctxT(t)
	if _, err := fa.store.Lease(ctx, instanceA); err != nil {
		t.Fatal(err)
	}
	if epoch, err := fb.store.Lease(ctx, instanceB); err != nil || epoch != 1 {
		t.Fatalf("another account's lease: %d %v", epoch, err)
	}
	if err := fb.store.Release(ctx, instanceA); err != nil {
		t.Fatal(err)
	}
	if _, err := openFixture(t, b, a.TenantID, a.AccountID, sharedKey).store.Lease(ctx, instanceB); err != nil {
		t.Fatalf("a login leases its own account whatever ids it is given: %v", err)
	}
	var instance string
	if err := a.Superuser.QueryRow(ctx, "SELECT instance FROM runner_leases WHERE account_id = $1", a.AccountID).Scan(&instance); err != nil {
		t.Fatal(err)
	}
	if instance != instanceA {
		t.Fatal("another login changed the lease")
	}
}

func TestAuxiliaryCallsAreNotBehindTheInbox(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	if _, err := f.store.Lease(ctx, instanceA); err != nil {
		t.Fatal(err)
	}
	release := blockInbox(t, acc)
	appended := make(chan error, 1)
	go func() { appended <- f.store.AppendInbox(ctx, f.sealEvent(t, "blocked")) }()
	waitForLockWait(t, acc)
	quick, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if _, err := f.store.Lease(quick, instanceA); err != nil {
		t.Fatalf("renewal behind the inbox: %v", err)
	}
	if n, err := f.store.InboxBacklog(quick); err != nil || n != 0 {
		t.Fatalf("backlog behind the inbox: %d %v", n, err)
	}
	if err := f.store.Release(quick, instanceA); err != nil {
		t.Fatalf("release behind the inbox: %v", err)
	}
	release()
	if err := <-appended; err != nil {
		t.Fatal(err)
	}
}

func TestAuxiliaryRecoversFromTerminatedBackend(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	if _, err := f.store.Lease(ctx, instanceA); err != nil {
		t.Fatal(err)
	}
	for round := range 3 {
		old := store.AuxPID(f.store)
		terminateInbox(t, acc, old)
		if epoch, err := f.store.Lease(ctx, instanceA); err != nil || epoch != 1 {
			t.Fatalf("round %d: %d %v", round, epoch, err)
		}
		if now := store.AuxPID(f.store); now == old || now == 0 {
			t.Fatal("the auxiliary connection did not reconnect")
		}
	}
}

func TestConnectionBudget(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := range 8 {
		wg.Go(func() {
			for j := range 10 {
				name := []byte(fmt.Sprint(i, "/", j))
				if err := f.kv.Put(ctx, "b", name, name); err != nil {
					errs <- err
				}
				if err := f.kv.Update(ctx, "c", []byte("n"), func(old []byte, _ bool) ([]byte, error) { return append(old, 1), nil }); err != nil {
					errs <- err
				}
				if err := f.store.AppendInbox(ctx, f.sealEvent(t, string(name))); err != nil {
					errs <- err
				}
				if _, err := f.store.InboxBacklog(ctx); err != nil {
					errs <- err
				}
				if _, err := f.store.Lease(ctx, instanceA); err != nil {
					errs <- err
				}
			}
		})
	}
	stop := make(chan struct{})
	peak := make(chan int, 1)
	go func() {
		top := 0
		for {
			var n int
			if err := acc.Superuser.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename = $1", acc.Role).Scan(&n); err == nil && n > top {
				top = n
			}
			select {
			case <-stop:
				peak <- top
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
	}()
	wg.Wait()
	close(stop)
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if top := <-peak; top > store.MaxConns || top < 3 {
		t.Fatalf("peak of %d connections, budget %d", top, store.MaxConns)
	}
}

func TestAccountDeleted(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	if _, err := acc.Superuser.Exec(ctx, "UPDATE accounts SET wrapped_key = NULL WHERE id = $1", acc.AccountID); err != nil {
		t.Fatal(err)
	}
	_, err := f.store.Account(ctx)
	if !errors.Is(err, store.ErrAccountDeleted) || !errors.Is(err, keys.ErrAccountDeleted) {
		t.Fatalf("got %v", err)
	}
}

func TestAppendInboxPayloadLimit(t *testing.T) {
	t.Parallel()
	f := newFixture(t, testdb.NewAccount(t), sharedKey)
	ctx := ctxT(t)
	largest := make([]byte, store.MaxInboxPayload-30)
	sealed, err := f.inbox.Seal(largest[:store.MaxInboxPayload-33])
	if err != nil {
		t.Fatal(err)
	}
	if len(sealed) != store.MaxInboxPayload {
		t.Fatalf("sealed %d bytes", len(sealed))
	}
	if err := f.store.AppendInbox(ctx, sealed); err != nil {
		t.Fatalf("1 MiB payload: %v", err)
	}
	over, err := f.inbox.Seal(largest[:store.MaxInboxPayload-32])
	if err != nil {
		t.Fatal(err)
	}
	if err := f.store.AppendInbox(ctx, over); !errors.Is(err, store.ErrPayloadTooLarge) || store.Transient(err) {
		t.Fatalf("over 1 MiB: %v", err)
	}
}

func TestTransient(t *testing.T) {
	transient := []error{
		store.ErrBacklogFull,
		store.ErrRetryable,
		fmt.Errorf("wrapped: %w", store.ErrBacklogFull),
		errors.Join(store.ErrRetryable, io.ErrUnexpectedEOF),
	}
	for _, code := range []string{"08000", "08006", "08P01", "40001", "40P01", "57P01", "53400"} {
		transient = append(transient, fmt.Errorf("x: %w", &pgconn.PgError{Code: code}))
	}
	for _, err := range transient {
		if !store.Transient(err) {
			t.Errorf("%v is not transient", err)
		}
	}
	for _, err := range []error{
		nil,
		context.Canceled,
		context.DeadlineExceeded,
		io.ErrUnexpectedEOF,
		store.ErrInvalidPayload,
		store.ErrPayloadTooLarge,
		store.ErrLeaseHeld,
		store.ErrClosed,
		&pgconn.PgError{Code: "42501"},
		&pgconn.PgError{Code: "23514"},
		&pgconn.PgError{Code: "57014"},
		&pgconn.PgError{Code: "55P03"},
		&pgconn.PgError{Code: "53300"},
	} {
		if store.Transient(err) {
			t.Errorf("%v is transient", err)
		}
	}
}

func TestAppendInboxClassifiesErrors(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	fillInbox(t, acc, 5000)
	if err := f.store.AppendInbox(ctx, f.sealEvent(t, "over")); !errors.Is(err, store.ErrBacklogFull) || !store.Transient(err) {
		t.Fatalf("full backlog: %v", err)
	}
	if _, err := acc.Superuser.Exec(ctx, fmt.Sprintf("ALTER ROLE %q NOLOGIN", acc.Role)); err != nil {
		t.Fatal(err)
	}
	terminateInbox(t, acc, store.InboxPID(f.store))
	err := f.store.AppendInbox(ctx, f.sealEvent(t, "x"))
	if err == nil || store.Transient(err) {
		t.Fatalf("refused login: %v", err)
	}
	if _, err := acc.Superuser.Exec(ctx, fmt.Sprintf("ALTER ROLE %q LOGIN", acc.Role)); err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := f.store.AppendInbox(cancelled, f.sealEvent(t, "x")); err == nil || store.Transient(err) {
		t.Fatalf("cancelled: %v", err)
	}
}

func TestAppendInboxTreatsRefusedConnectionsAsTransient(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	if err := f.store.AppendInbox(ctx, f.sealEvent(t, "first")); err != nil {
		t.Fatal(err)
	}
	if _, err := acc.Superuser.Exec(ctx, fmt.Sprintf("ALTER ROLE %q CONNECTION LIMIT 0", acc.Role)); err != nil {
		t.Fatal(err)
	}
	terminateInbox(t, acc, store.InboxPID(f.store))
	err := f.store.AppendInbox(ctx, f.sealEvent(t, "refused"))
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "53300" || !store.Transient(err) {
		t.Fatalf("connection refused for too many connections: %v", err)
	}
	if _, err := acc.Superuser.Exec(ctx, fmt.Sprintf("ALTER ROLE %q CONNECTION LIMIT %d", acc.Role, testdb.RoleConnLimit)); err != nil {
		t.Fatal(err)
	}
	if err := f.store.AppendInbox(ctx, f.sealEvent(t, "after")); err != nil {
		t.Fatal(err)
	}
}

func TestConnectFailuresAreTransientUnlessPermanent(t *testing.T) {
	ctx := context.Background()
	for _, code := range []string{"57P03", "53300", "57P01", "08006", "53100", "XX000"} {
		err := fmt.Errorf("connect: %w", &pgconn.PgError{Severity: "FATAL", Code: code})
		if !store.Transient(store.ClassifyConnect(ctx, err)) {
			t.Errorf("connect failure %s is not transient", code)
		}
	}
	for _, code := range []string{"28000", "28P01", "3D000", "42501"} {
		err := fmt.Errorf("connect: %w", &pgconn.PgError{Severity: "FATAL", Code: code})
		if store.Transient(store.ClassifyConnect(ctx, err)) {
			t.Errorf("connect failure %s is transient", code)
		}
	}
	if !store.Transient(store.ClassifyConnect(ctx, io.ErrUnexpectedEOF)) {
		t.Error("a dial failure is not transient")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if store.Transient(store.ClassifyConnect(cancelled, context.Canceled)) {
		t.Error("a cancelled connect is transient")
	}
}

func TestDisconnectClosesEveryConnection(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	connections := func() int {
		var n int
		if err := acc.Superuser.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename = $1", acc.Role).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	use := func() {
		if err := f.kv.Put(ctx, "b", []byte("n"), []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := f.store.AppendInbox(ctx, f.sealEvent(t, "e")); err != nil {
			t.Fatal(err)
		}
		if _, err := f.store.Lease(ctx, instanceA); err != nil {
			t.Fatal(err)
		}
	}
	use()
	if n := connections(); n != store.MaxConns {
		t.Fatalf("%d connections in use, want %d", n, store.MaxConns)
	}
	f.store.Disconnect()
	deadline := time.Now().Add(10 * time.Second)
	for connections() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d connections after Disconnect", connections())
		}
		time.Sleep(10 * time.Millisecond)
	}
	use()
	f.store.Close()
	f.store.Disconnect()
}
