package store_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"testing/quick"

	"github.com/comms-broker/gm-runner/internal/keys"
	"github.com/comms-broker/gm-runner/internal/seal"
	"github.com/comms-broker/gm-runner/internal/store"
	"github.com/comms-broker/gm-runner/internal/testdb"
)

func TestKVRoundTrip(t *testing.T) {
	t.Parallel()
	f := newFixture(t, testdb.NewAccount(t), sharedKey)
	ctx := ctxT(t)
	kv := f.kv
	if _, ok, err := kv.Get(ctx, "sessions", []byte("missing")); err != nil || ok {
		t.Fatalf("missing: ok=%v err=%v", ok, err)
	}
	name := []byte{0, 1, 2, 0xff}
	for _, v := range [][]byte{[]byte("first"), []byte("second"), {}} {
		if err := kv.Put(ctx, "sessions", name, v); err != nil {
			t.Fatal(err)
		}
		got, ok, err := kv.Get(ctx, "sessions", name)
		if err != nil || !ok || !bytes.Equal(got, v) {
			t.Fatalf("get %q: %q ok=%v err=%v", v, got, ok, err)
		}
	}
	if err := kv.Put(ctx, "pre_keys", name, []byte("other bucket")); err != nil {
		t.Fatal(err)
	}
	if err := kv.Delete(ctx, "sessions", name); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := kv.Get(ctx, "sessions", name); err != nil || ok {
		t.Fatalf("after delete: ok=%v err=%v", ok, err)
	}
	if err := kv.Delete(ctx, "sessions", name); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := kv.Get(ctx, "pre_keys", name); err != nil || !ok || string(got) != "other bucket" {
		t.Fatal("delete touched another bucket")
	}
}

func TestKVScanAndDeleteAll(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	want := map[string]string{}
	for i := range 50 {
		n, v := fmt.Sprintf("name-%d", i), fmt.Sprintf("value-%d", i)
		want[n] = v
		if err := f.kv.Put(ctx, "identity_keys", []byte(n), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.kv.Put(ctx, "other", []byte("x"), []byte("y")); err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	if err := f.kv.Scan(ctx, "identity_keys", func(name, value []byte) error {
		got[string(name)] = string(value)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("scan returned %d entries", len(got))
	}
	stop := errors.New("stop")
	calls := 0
	if err := f.kv.Scan(ctx, "identity_keys", func(_, _ []byte) error {
		calls++
		return stop
	}); !errors.Is(err, stop) || calls != 1 {
		t.Fatalf("scan did not stop: %v after %d", err, calls)
	}
	if err := f.kv.Scan(ctx, "empty", func(_, _ []byte) error { return errors.New("called") }); err != nil {
		t.Fatal(err)
	}
	if err := f.kv.DeleteAll(ctx); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := acc.Superuser.QueryRow(ctx, "SELECT count(*) FROM device_store WHERE account_id = $1", acc.AccountID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("%d rows survive DeleteAll", n)
	}
}

func TestKVValidation(t *testing.T) {
	t.Parallel()
	f := newFixture(t, testdb.NewAccount(t), sharedKey)
	ctx := ctxT(t)
	for _, b := range []string{"", "has space", "slash/", "#account-lock", string(bytes.Repeat([]byte("a"), 65)), "naïve"} {
		if err := f.kv.Put(ctx, b, []byte("n"), []byte("v")); !errors.Is(err, store.ErrInvalidBucket) {
			t.Errorf("bucket %q: %v", b, err)
		}
		if _, _, err := f.kv.Get(ctx, b, []byte("n")); !errors.Is(err, store.ErrInvalidBucket) {
			t.Errorf("bucket %q: %v", b, err)
		}
	}
	if err := f.kv.Put(ctx, "b", make([]byte, store.MaxNameSize+1), nil); !errors.Is(err, store.ErrNameTooLong) {
		t.Errorf("long name: %v", err)
	}
	if err := f.kv.Put(ctx, "b", []byte("n"), make([]byte, store.MaxValueSize+1)); !errors.Is(err, store.ErrValueTooLarge) {
		t.Errorf("large value: %v", err)
	}
	if err := f.kv.Put(ctx, "A-z_0.9:x", make([]byte, store.MaxNameSize), make([]byte, store.MaxValueSize)); err != nil {
		t.Errorf("largest entry: %v", err)
	}
}

func TestDeviceStoreNeedsDeviceStoreSealer(t *testing.T) {
	t.Parallel()
	f := newFixture(t, testdb.NewAccount(t), sharedKey)
	in, err := f.master.Sealer(keys.LabelInboxSeal, f.acc.TenantID, f.acc.AccountID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.DeviceStore(in); !errors.Is(err, store.ErrWrongLabel) {
		t.Fatalf("got %v", err)
	}
	if _, err := f.store.DeviceStore(nil); !errors.Is(err, store.ErrWrongLabel) {
		t.Fatalf("got %v", err)
	}
}

func TestUpdateSemantics(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	name := []byte("n")
	if err := f.kv.Update(ctx, "b", name, func(old []byte, ok bool) ([]byte, error) {
		if ok || old != nil {
			t.Error("missing row reported as present")
		}
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := f.kv.Get(ctx, "b", name); ok {
		t.Fatal("nil on a missing row created one")
	}
	if err := f.kv.Update(ctx, "b", name, func(_ []byte, _ bool) ([]byte, error) { return []byte("v1"), nil }); err != nil {
		t.Fatal(err)
	}
	updatedAt := func() string {
		var s string
		if err := acc.Superuser.QueryRow(ctx, "SELECT updated_at::text FROM device_store WHERE account_id = $1 AND bucket = 'b'", acc.AccountID).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	before := updatedAt()
	if err := f.kv.Update(ctx, "b", name, func(old []byte, ok bool) ([]byte, error) {
		if !ok || string(old) != "v1" {
			t.Errorf("old %q ok=%v", old, ok)
		}
		return []byte("v1"), nil
	}); err != nil {
		t.Fatal(err)
	}
	if updatedAt() != before {
		t.Fatal("an unchanged value was rewritten")
	}
	boom := errors.New("boom")
	if err := f.kv.Update(ctx, "b", name, func(_ []byte, _ bool) ([]byte, error) { return []byte("v2"), boom }); !errors.Is(err, boom) {
		t.Fatalf("got %v", err)
	}
	if got, _, _ := f.kv.Get(ctx, "b", name); string(got) != "v1" {
		t.Fatal("failed update changed the value")
	}
	if err := f.kv.Update(ctx, "b", name, func(_ []byte, _ bool) ([]byte, error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := f.kv.Get(ctx, "b", name); ok {
		t.Fatal("nil did not delete the row")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := f.kv.Update(cancelled, "b", name, func(_ []byte, _ bool) ([]byte, error) { return []byte("x"), nil }); err == nil {
		t.Fatal("update with a cancelled context succeeded")
	}
	if err := f.kv.Put(ctx, "b", name, []byte("still works")); err != nil {
		t.Fatal(err)
	}
}

func TestUpdateSerialisesConcurrentUpdaters(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	stores := []*fixture{newFixture(t, acc, sharedKey), newFixture(t, acc, sharedKey)}
	ctx := ctxT(t)
	const workers, rounds = 12, 15
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := range workers {
		f := stores[w%len(stores)]
		wg.Go(func() {
			for range rounds {
				err := f.kv.Update(ctx, "counter", []byte("c"), func(old []byte, ok bool) ([]byte, error) {
					var n uint64
					if ok {
						n = binary.BigEndian.Uint64(old)
					}
					return binary.BigEndian.AppendUint64(nil, n+1), nil
				})
				if err != nil {
					errs <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	got, ok, err := stores[0].kv.Get(ctx, "counter", []byte("c"))
	if err != nil || !ok {
		t.Fatal(err)
	}
	if n := binary.BigEndian.Uint64(got); n != workers*rounds {
		t.Fatalf("counter %d, want %d: updates were lost", n, workers*rounds)
	}
}

func TestUpdateSerialisesWithPutAndDeleteAll(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	a, b := newFixture(t, acc, sharedKey), newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	entered := make(chan struct{})
	proceed := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- a.kv.Update(ctx, "b", []byte("n"), func(_ []byte, _ bool) ([]byte, error) {
			close(entered)
			<-proceed
			return []byte("from update"), nil
		})
	}()
	<-entered
	putDone := make(chan error, 1)
	go func() { putDone <- b.kv.Put(ctx, "b", []byte("n"), []byte("from put")) }()
	waitForLockWait(t, acc)
	close(proceed)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := <-putDone; err != nil {
		t.Fatal(err)
	}
	if got, _, _ := a.kv.Get(ctx, "b", []byte("n")); string(got) != "from put" {
		t.Fatalf("got %q: put was not ordered after the update", got)
	}

	if err := a.kv.Put(ctx, "b", []byte("other"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	entered, proceed = make(chan struct{}), make(chan struct{})
	go func() {
		done <- a.kv.Update(ctx, "b", []byte("other"), func(_ []byte, _ bool) ([]byte, error) {
			close(entered)
			<-proceed
			return []byte("v"), nil
		})
	}()
	<-entered
	wiped := make(chan error, 1)
	go func() { wiped <- b.kv.DeleteAll(ctx) }()
	waitForLockWait(t, acc)
	close(proceed)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := <-wiped; err != nil {
		t.Fatal(err)
	}
	var n int
	if err := acc.Superuser.QueryRow(ctx, "SELECT count(*) FROM device_store WHERE account_id = $1", acc.AccountID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("%d rows survive a DeleteAll that waited for an Update", n)
	}
}

func TestUpdateOfAMissingRowIsInvisibleUntilCommitted(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	a, b := newFixture(t, acc, sharedKey), newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	entered, proceed := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- a.kv.Update(ctx, "b", []byte("fresh"), func(old []byte, ok bool) ([]byte, error) {
			close(entered)
			<-proceed
			return nil, nil
		})
	}()
	<-entered
	if _, ok, err := b.kv.Get(ctx, "b", []byte("fresh")); err != nil || ok {
		t.Fatalf("claimed row visible: ok=%v err=%v", ok, err)
	}
	if err := b.kv.Scan(ctx, "b", func(_, _ []byte) error { return errors.New("claimed row scanned") }); err != nil {
		t.Fatal(err)
	}
	second := make(chan error, 1)
	go func() {
		second <- b.kv.Update(ctx, "b", []byte("fresh"), func(old []byte, ok bool) ([]byte, error) {
			if ok {
				return nil, errors.New("the first update's claim leaked")
			}
			return []byte("second"), nil
		})
	}()
	waitForLockWait(t, acc)
	close(proceed)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := <-second; err != nil {
		t.Fatal(err)
	}
	if got, ok, err := a.kv.Get(ctx, "b", []byte("fresh")); err != nil || !ok || string(got) != "second" {
		t.Fatalf("got %q ok=%v err=%v", got, ok, err)
	}
}

func TestCiphertextAtRest(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	name, value := []byte("plain-name-marker"), []byte("plain-value-marker")
	if err := f.kv.Put(ctx, "sessions", name, value); err != nil {
		t.Fatal(err)
	}
	if err := f.kv.Session().Save(ctx, []byte("session-blob-marker")); err != nil {
		t.Fatal(err)
	}
	rows, err := acc.Superuser.Query(ctx, "SELECT bucket, key, value FROM device_store WHERE account_id = $1", acc.AccountID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	id := f.master.KeyID()
	n := 0
	for rows.Next() {
		var bucket string
		var key, val []byte
		if err := rows.Scan(&bucket, &key, &val); err != nil {
			t.Fatal(err)
		}
		n++
		if len(key) != 32 {
			t.Errorf("%s: key is %d bytes", bucket, len(key))
		}
		if val[0] != seal.Version || !bytes.Equal(val[1:5], id[:]) || len(val) < seal.Overhead {
			t.Errorf("%s: value is not sealed under the account key", bucket)
		}
		for _, marker := range [][]byte{name, value, []byte("session-blob-marker"), []byte("libgm"), []byte("marker")} {
			if bytes.Contains(key, marker) || bytes.Contains(val, marker) {
				t.Errorf("%s: plaintext at rest", bucket)
			}
		}
		if !bytes.Equal(key, f.kv.LookupKeyForTest(bucket, name)) && bucket == "sessions" {
			t.Errorf("hidden key is not LookupKey(bucket, name)")
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("%d rows", n)
	}
}

func TestWrongKeyFailsToOpen(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	if err := f.kv.Put(ctx, "sessions", []byte("n"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	ds, err := f.master.Sealer(keys.LabelDeviceStore, acc.TenantID, acc.AccountID)
	if err != nil {
		t.Fatal(err)
	}
	other, err := keys.FromBytes(bytes.Repeat([]byte{0x77}, 32))
	if err != nil {
		t.Fatal(err)
	}
	sub, err := other.Subkey(keys.LabelDeviceStore)
	if err != nil {
		t.Fatal(err)
	}
	wrongKeySameID, err := seal.New(sub, f.master.KeyID(), keys.LabelDeviceStore, acc.TenantID, acc.AccountID)
	if err != nil {
		t.Fatal(err)
	}
	wrongSubkey, err := f.store.DeviceStore(wrongKeySameID)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := wrongSubkey.Get(ctx, "sessions", []byte("n")); err != nil {
		t.Fatalf("other subkey hides names elsewhere, want missing: %v", err)
	}
	if err := wrongSubkey.Scan(ctx, "sessions", func(_, _ []byte) error { return nil }); !errors.Is(err, seal.ErrAuth) {
		t.Fatalf("scan with another key: %v", err)
	}
	moved, err := seal.New(mustSubkey(t, f.master), [4]byte{9, 9, 9, 9}, keys.LabelDeviceStore, acc.TenantID, acc.AccountID)
	if err != nil {
		t.Fatal(err)
	}
	otherID, err := f.store.DeviceStore(moved)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := otherID.Get(ctx, "sessions", []byte("n")); !errors.Is(err, seal.ErrKeyID) {
		t.Fatalf("other key id: %v", err)
	}
	if _, _, err := mustKV(t, f.store, ds).Get(ctx, "sessions", []byte("n")); err != nil {
		t.Fatal(err)
	}
}

func mustSubkey(t *testing.T, m *keys.Master) []byte {
	t.Helper()
	sub, err := m.Subkey(keys.LabelDeviceStore)
	if err != nil {
		t.Fatal(err)
	}
	return sub
}

func mustKV(t *testing.T, s *store.Store, sealer *seal.Sealer) *store.KV {
	t.Helper()
	kv, err := s.DeviceStore(sealer)
	if err != nil {
		t.Fatal(err)
	}
	return kv
}

func TestSwappedRowsAreRejected(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	f := newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	for _, n := range []string{"alice", "bob"} {
		if err := f.kv.Put(ctx, "sessions", []byte(n), []byte("value of "+n)); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.kv.Put(ctx, "pre_keys", []byte("alice"), []byte("pre key")); err != nil {
		t.Fatal(err)
	}
	alice, bob := f.kv.LookupKeyForTest("sessions", []byte("alice")), f.kv.LookupKeyForTest("sessions", []byte("bob"))
	if _, err := acc.Superuser.Exec(ctx, `UPDATE device_store d SET value = s.value
		FROM device_store s
		WHERE d.account_id = $1 AND s.account_id = $1 AND d.bucket = 'sessions' AND s.bucket = 'sessions'
		AND d.key <> s.key AND d.key IN ($2, $3) AND s.key IN ($2, $3)`, acc.AccountID, alice, bob); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"alice", "bob"} {
		if _, ok, err := f.kv.Get(ctx, "sessions", []byte(n)); !errors.Is(err, store.ErrMismatch) || ok {
			t.Errorf("%s after swap: ok=%v err=%v", n, ok, err)
		}
		if err := f.kv.Update(ctx, "sessions", []byte(n), func(_ []byte, _ bool) ([]byte, error) { return []byte("x"), nil }); !errors.Is(err, store.ErrMismatch) {
			t.Errorf("%s update after swap: %v", n, err)
		}
	}
	if err := f.kv.Scan(ctx, "sessions", func(_, _ []byte) error { return nil }); !errors.Is(err, store.ErrMismatch) {
		t.Errorf("scan after swap: %v", err)
	}
	if _, err := acc.Superuser.Exec(ctx, `UPDATE device_store SET bucket = 'sessions_moved' WHERE account_id = $1 AND bucket = 'pre_keys'`, acc.AccountID); err != nil {
		t.Fatal(err)
	}
	if err := f.kv.Scan(ctx, "sessions_moved", func(_, _ []byte) error { return nil }); !errors.Is(err, store.ErrMismatch) {
		t.Errorf("scan of a moved bucket: %v", err)
	}
	if _, err := acc.Superuser.Exec(ctx, `UPDATE device_store SET bucket = 'pre_keys', key = $2 WHERE account_id = $1 AND bucket = 'sessions_moved'`,
		acc.AccountID, f.kv.LookupKeyForTest("pre_keys", []byte("carol"))); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := f.kv.Get(ctx, "pre_keys", []byte("carol")); !errors.Is(err, store.ErrMismatch) || ok {
		t.Errorf("value moved under another name: ok=%v err=%v", ok, err)
	}
}

func TestValueFromAnotherAccountIsRejected(t *testing.T) {
	t.Parallel()
	a := testdb.NewAccount(t)
	b := testdb.NewAccount(t, testdb.Options{TenantID: a.TenantID})
	fa, fb := newFixture(t, a, sharedKey), newFixture(t, b, sharedKey)
	ctx := ctxT(t)
	if err := fa.kv.Put(ctx, "sessions", []byte("n"), []byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := fb.kv.Put(ctx, "sessions", []byte("n"), []byte("b")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Superuser.Exec(ctx, `UPDATE device_store SET value = (SELECT value FROM device_store WHERE account_id = $2)
		WHERE account_id = $1`, a.AccountID, b.AccountID); err != nil {
		t.Fatal(err)
	}
	if _, _, err := fa.kv.Get(ctx, "sessions", []byte("n")); !errors.Is(err, seal.ErrAuth) {
		t.Fatalf("got %v", err)
	}
}

func TestPlaintextEncoding(t *testing.T) {
	f := func(bucketSeed uint8, name, value []byte) bool {
		bucket := string(bytes.Repeat([]byte("b"), int(bucketSeed%64)+1))
		gb, gn, gv, err := store.DecodePlaintext(store.EncodePlaintext(bucket, name, value))
		return err == nil && gb == bucket && bytes.Equal(gn, name) && bytes.Equal(gv, value)
	}
	if err := quick.Check(f, nil); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{nil, {1}, {2, 0, 0}, {1, 5, 'a'}, {1, 1, 'a', 0x80}, {1, 1, 'a', 9, 'x'}} {
		if _, _, _, err := store.DecodePlaintext(bad); !errors.Is(err, store.ErrMismatch) {
			t.Errorf("%x decoded: %v", bad, err)
		}
	}
}

func FuzzDecodePlaintext(f *testing.F) {
	f.Add(store.EncodePlaintext("b", []byte("n"), []byte("v")))
	f.Add([]byte{1, 0, 0})
	f.Fuzz(func(t *testing.T, in []byte) {
		b, n, v, err := store.DecodePlaintext(in)
		if err != nil {
			return
		}
		if !bytes.Equal(store.EncodePlaintext(b, n, v), in) {
			t.Fatal("decode is not the inverse of encode")
		}
	})
}

func TestSession(t *testing.T) {
	t.Parallel()
	f := newFixture(t, testdb.NewAccount(t), sharedKey)
	ctx := ctxT(t)
	s := f.kv.Session()
	if _, ok, err := s.Load(ctx); err != nil || ok {
		t.Fatalf("fresh account has a session: %v", err)
	}
	if err := s.Save(ctx, nil); !errors.Is(err, store.ErrEmptySession) {
		t.Fatalf("empty blob: %v", err)
	}
	for _, blob := range []string{`{"v":1}`, `{"v":1,"auth":{}}`} {
		if err := s.Save(ctx, []byte(blob)); err != nil {
			t.Fatal(err)
		}
		got, ok, err := s.Load(ctx)
		if err != nil || !ok || string(got) != blob {
			t.Fatalf("load: %v", err)
		}
	}
	if err := s.Wipe(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.Load(ctx); err != nil || ok {
		t.Fatalf("session survives wipe: %v", err)
	}
}

func TestState(t *testing.T) {
	t.Parallel()
	f := newFixture(t, testdb.NewAccount(t), sharedKey)
	ctx := ctxT(t)
	st := f.kv.State()
	if err := st.Put(ctx, "budget", []byte{1, 2}); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := st.Get(ctx, "budget"); err != nil || !ok || !bytes.Equal(got, []byte{1, 2}) {
		t.Fatal("state round trip failed")
	}
	if err := st.Update(ctx, "budget", func(old []byte, _ bool) ([]byte, error) { return append(old, 3), nil }); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := st.Get(ctx, "budget"); !bytes.Equal(got, []byte{1, 2, 3}) {
		t.Fatal("state update failed")
	}
	if err := st.Put(ctx, "big", make([]byte, store.MaxStateValueSize+1)); !errors.Is(err, store.ErrValueTooLarge) {
		t.Fatalf("large state: %v", err)
	}
	if err := st.Update(ctx, "big", func(_ []byte, _ bool) ([]byte, error) { return make([]byte, store.MaxStateValueSize+1), nil }); !errors.Is(err, store.ErrValueTooLarge) {
		t.Fatalf("large state update: %v", err)
	}
	if err := st.Put(ctx, "", nil); !errors.Is(err, store.ErrInvalidName) {
		t.Fatalf("empty name: %v", err)
	}
	if err := st.Delete(ctx, "budget"); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := st.Get(ctx, "budget"); ok {
		t.Fatal("state survives delete")
	}
	if _, ok, _ := f.kv.Get(ctx, store.BucketRunnerState, []byte("budget")); ok {
		t.Fatal("state is not in the runner_state bucket")
	}
}

func TestDirectChatsSwap(t *testing.T) {
	t.Parallel()
	f := newFixture(t, testdb.NewAccount(t), sharedKey)
	ctx := ctxT(t)
	dc := f.kv.DirectChats()
	steps := []struct {
		conv, prev string
		changed    bool
	}{
		{"conv-rcs", "", true},
		{"conv-rcs", "conv-rcs", false},
		{"conv-sms", "conv-rcs", true},
		{"conv-sms", "conv-sms", false},
	}
	for i, s := range steps {
		prev, changed, err := dc.Swap(ctx, "gm:+15550100123", s.conv)
		if err != nil {
			t.Fatal(err)
		}
		if prev != s.prev || changed != s.changed {
			t.Fatalf("step %d: prev %q changed %v", i, prev, changed)
		}
	}
	if got, ok, err := dc.Get(ctx, "gm:+15550100123"); err != nil || !ok || got != "conv-sms" {
		t.Fatal("get after swap")
	}
	if _, ok, err := dc.Get(ctx, "gm:+15550100999"); err != nil || ok {
		t.Fatal("unknown participant found")
	}
	if _, _, err := dc.Swap(ctx, "", "c"); !errors.Is(err, store.ErrInvalidID) {
		t.Fatalf("empty participant: %v", err)
	}
	if _, _, err := dc.Swap(ctx, "p", string(make([]byte, store.MaxIDSize+1))); !errors.Is(err, store.ErrInvalidID) {
		t.Fatalf("long conversation: %v", err)
	}
	if err := dc.Delete(ctx, "gm:+15550100123"); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := dc.Get(ctx, "gm:+15550100123"); ok {
		t.Fatal("survives delete")
	}
}

func TestDirectChatsConcurrentSwapsFormAChain(t *testing.T) {
	t.Parallel()
	acc := testdb.NewAccount(t)
	a, b := newFixture(t, acc, sharedKey), newFixture(t, acc, sharedKey)
	ctx := ctxT(t)
	const n = 16
	type result struct {
		conv, prev string
		changed    bool
	}
	results := make(chan result, n)
	var wg sync.WaitGroup
	for i := range n {
		f := []*fixture{a, b}[i%2]
		wg.Go(func() {
			conv := fmt.Sprintf("conv-%02d", i)
			prev, changed, err := f.kv.DirectChats().Swap(ctx, "gm:+15550100777", conv)
			if err != nil {
				t.Error(err)
			}
			results <- result{conv, prev, changed}
		})
	}
	wg.Wait()
	close(results)
	next := map[string]string{}
	for r := range results {
		if !r.changed {
			t.Fatal("a swap to a new conversation reported no change")
		}
		if _, dup := next[r.prev]; dup {
			t.Fatalf("two swaps saw the same previous value")
		}
		next[r.prev] = r.conv
	}
	chain := []string{}
	for cur := next[""]; cur != ""; cur = next[cur] {
		chain = append(chain, cur)
	}
	if len(chain) != n {
		t.Fatalf("chain has %d links, want %d", len(chain), n)
	}
	last, _, err := a.kv.DirectChats().Get(ctx, "gm:+15550100777")
	if err != nil || last != chain[n-1] {
		t.Fatal("stored value is not the end of the chain")
	}
	sorted := append([]string(nil), chain...)
	sort.Strings(sorted)
	if sorted[0] != "conv-00" || sorted[n-1] != fmt.Sprintf("conv-%02d", n-1) {
		t.Fatal("chain lost a conversation")
	}
}
