package store

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"regexp"

	"github.com/jackc/pgx/v5"

	"github.com/comms-broker/gm-runner/internal/seal"
)

const (
	MaxNameSize  = 1024
	MaxValueSize = 1 << 20

	deviceStoreLabel = "device-store"
	accountLockName  = "#account-lock"
	plaintextVersion = 0x01

	kvGetSQL = "SELECT value FROM device_store WHERE tenant_id = $1 AND account_id = $2 AND bucket = $3 AND key = $4"
	kvPutSQL = "INSERT INTO device_store (tenant_id, account_id, bucket, key, value, updated_at) VALUES ($1, $2, $3, $4, $5, now()) " +
		"ON CONFLICT (account_id, bucket, key) DO UPDATE SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at"
	kvDeleteSQL    = "DELETE FROM device_store WHERE tenant_id = $1 AND account_id = $2 AND bucket = $3 AND key = $4"
	kvScanSQL      = "SELECT key, value FROM device_store WHERE tenant_id = $1 AND account_id = $2 AND bucket = $3 ORDER BY key"
	kvDeleteAllSQL = "DELETE FROM device_store WHERE tenant_id = $1 AND account_id = $2"
	lockSharedSQL  = "SELECT pg_advisory_xact_lock_shared($1::bigint)"
	lockSQL        = "SELECT pg_advisory_xact_lock($1::bigint)"
)

var (
	ErrWrongLabel     = errors.New("store: the device store needs a device-store sealer")
	ErrInvalidBucket  = errors.New("store: invalid bucket name")
	ErrNameTooLong    = errors.New("store: name too long")
	ErrValueTooLarge  = errors.New("store: value too large")
	ErrMismatch       = errors.New("store: sealed value does not belong to this row")
	errBadPlaintext   = fmt.Errorf("%w: malformed plaintext", ErrMismatch)
	bucketNamePattern = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,64}$`)
)

type KV struct {
	s           *Store
	sealer      *seal.Sealer
	accountLock int64
}

func (s *Store) DeviceStore(sealer *seal.Sealer) (*KV, error) {
	if sealer == nil || sealer.Label() != deviceStoreLabel {
		return nil, ErrWrongLabel
	}
	return &KV{s: s, sealer: sealer, accountLock: lockID(sealer.LookupKey(accountLockName, nil))}, nil
}

func lockID(hidden []byte) int64 {
	return int64(binary.BigEndian.Uint64(hidden[:8])) //nolint:gosec // reinterpreting 64 hash bits as a lock id
}

func checkName(bucket string, name []byte) error {
	if !bucketNamePattern.MatchString(bucket) {
		return ErrInvalidBucket
	}
	if len(name) > MaxNameSize {
		return ErrNameTooLong
	}
	return nil
}

func encodePlaintext(bucket string, name, value []byte) []byte {
	out := make([]byte, 0, 1+2*binary.MaxVarintLen64+len(bucket)+len(name)+len(value))
	out = append(out, plaintextVersion)
	out = appendField(out, []byte(bucket))
	out = appendField(out, name)
	return append(out, value...)
}

func appendField(out, field []byte) []byte {
	out = binary.AppendUvarint(out, uint64(len(field)))
	return append(out, field...)
}

func readField(in []byte) (field, rest []byte, ok bool) {
	l, n := binary.Uvarint(in)
	var canonical [binary.MaxVarintLen64]byte
	if n <= 0 || binary.PutUvarint(canonical[:], l) != n {
		return nil, nil, false
	}
	in = in[n:]
	if l > uint64(len(in)) {
		return nil, nil, false
	}
	return in[:l], in[l:], true
}

func decodePlaintext(pt []byte) (bucket string, name, value []byte, err error) {
	if len(pt) < 1 || pt[0] != plaintextVersion {
		return "", nil, nil, errBadPlaintext
	}
	b, rest, ok := readField(pt[1:])
	if !ok {
		return "", nil, nil, errBadPlaintext
	}
	name, value, ok = readField(rest)
	if !ok {
		return "", nil, nil, errBadPlaintext
	}
	return string(b), name, value, nil
}

func (k *KV) seal(bucket string, name, value []byte) ([]byte, error) {
	if len(value) > MaxValueSize {
		return nil, ErrValueTooLarge
	}
	return k.sealer.Seal(encodePlaintext(bucket, name, value))
}

func (k *KV) open(bucket string, hidden, sealed []byte) (name, value []byte, err error) {
	pt, err := k.sealer.Open(sealed)
	if err != nil {
		return nil, nil, fmt.Errorf("store: open device store value: %w", err)
	}
	gotBucket, name, value, err := decodePlaintext(pt)
	if err != nil {
		return nil, nil, err
	}
	if gotBucket != bucket || subtle.ConstantTimeCompare(k.sealer.LookupKey(gotBucket, name), hidden) != 1 {
		return nil, nil, ErrMismatch
	}
	return name, value, nil
}

func (k *KV) Get(ctx context.Context, bucket string, name []byte) ([]byte, bool, error) {
	if err := checkName(bucket, name); err != nil {
		return nil, false, err
	}
	if k.s.closed.Load() {
		return nil, false, ErrClosed
	}
	hidden := k.sealer.LookupKey(bucket, name)
	b := k.s.batch()
	b.Queue(kvGetSQL, k.s.tenantID, k.s.accountID, bucket, hidden)
	br := k.s.pool.SendBatch(ctx, b)
	defer func() { _ = br.Close() }()
	if _, err := br.Exec(); err != nil {
		return nil, false, fmt.Errorf("store: get: %w", err)
	}
	var sealed []byte
	err := br.QueryRow().Scan(&sealed)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("store: get: %w", err)
	}
	if err := br.Close(); err != nil {
		return nil, false, fmt.Errorf("store: get: %w", err)
	}
	gotName, value, err := k.open(bucket, hidden, sealed)
	if err != nil {
		return nil, false, err
	}
	if !bytes.Equal(gotName, name) {
		return nil, false, ErrMismatch
	}
	return value, true, nil
}

func (k *KV) Put(ctx context.Context, bucket string, name, value []byte) error {
	if err := checkName(bucket, name); err != nil {
		return err
	}
	sealed, err := k.seal(bucket, name, value)
	if err != nil {
		return err
	}
	if k.s.closed.Load() {
		return ErrClosed
	}
	hidden := k.sealer.LookupKey(bucket, name)
	b := k.s.batch()
	b.Queue(lockSharedSQL, k.accountLock)
	b.Queue(lockSQL, lockID(hidden))
	b.Queue(kvPutSQL, k.s.tenantID, k.s.accountID, bucket, hidden, sealed)
	if err := execAll(k.s.pool.SendBatch(ctx, b), 4); err != nil {
		return fmt.Errorf("store: put: %w", err)
	}
	return nil
}

func (k *KV) Delete(ctx context.Context, bucket string, name []byte) error {
	if err := checkName(bucket, name); err != nil {
		return err
	}
	if k.s.closed.Load() {
		return ErrClosed
	}
	hidden := k.sealer.LookupKey(bucket, name)
	b := k.s.batch()
	b.Queue(lockSharedSQL, k.accountLock)
	b.Queue(lockSQL, lockID(hidden))
	b.Queue(kvDeleteSQL, k.s.tenantID, k.s.accountID, bucket, hidden)
	if err := execAll(k.s.pool.SendBatch(ctx, b), 4); err != nil {
		return fmt.Errorf("store: delete: %w", err)
	}
	return nil
}

func (k *KV) DeleteAll(ctx context.Context) error {
	if k.s.closed.Load() {
		return ErrClosed
	}
	b := k.s.batch()
	b.Queue(lockSQL, k.accountLock)
	b.Queue(kvDeleteAllSQL, k.s.tenantID, k.s.accountID)
	if err := execAll(k.s.pool.SendBatch(ctx, b), 3); err != nil {
		return fmt.Errorf("store: delete all: %w", err)
	}
	return nil
}

// Scan holds a pooled connection while fn runs, so fn must not call the store.
func (k *KV) Scan(ctx context.Context, bucket string, fn func(name, value []byte) error) error {
	if err := checkName(bucket, nil); err != nil {
		return err
	}
	if k.s.closed.Load() {
		return ErrClosed
	}
	b := k.s.batch()
	b.Queue(kvScanSQL, k.s.tenantID, k.s.accountID, bucket)
	br := k.s.pool.SendBatch(ctx, b)
	defer func() { _ = br.Close() }()
	if _, err := br.Exec(); err != nil {
		return fmt.Errorf("store: scan: %w", err)
	}
	rows, err := br.Query()
	if err != nil {
		return fmt.Errorf("store: scan: %w", err)
	}
	defer rows.Close()
	var hidden, sealed []byte
	for rows.Next() {
		if err := rows.Scan(&hidden, &sealed); err != nil {
			return fmt.Errorf("store: scan: %w", err)
		}
		name, value, err := k.open(bucket, hidden, sealed)
		if err != nil {
			return err
		}
		if err := fn(name, value); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("store: scan: %w", err)
	}
	rows.Close()
	if err := br.Close(); err != nil {
		return fmt.Errorf("store: scan: %w", err)
	}
	return nil
}

// Update holds a pooled connection while fn runs, so fn must not call the store; fn returning nil deletes the row.
func (k *KV) Update(ctx context.Context, bucket string, name []byte, fn func(old []byte, ok bool) ([]byte, error)) (err error) {
	if err := checkName(bucket, name); err != nil {
		return err
	}
	if k.s.closed.Load() {
		return ErrClosed
	}
	hidden := k.sealer.LookupKey(bucket, name)
	b := k.s.txBatch()
	b.Queue(lockSharedSQL, k.accountLock)
	b.Queue(lockSQL, lockID(hidden))
	b.Queue(kvGetSQL, k.s.tenantID, k.s.accountID, bucket, hidden)
	br := k.s.pool.SendBatch(ctx, b)
	tx := br.Tx()
	defer func() {
		if tx == nil {
			return
		}
		cctx, cancel := cleanupContext(ctx)
		defer cancel()
		_ = tx.Rollback(cctx)
	}()
	var sealed []byte
	found := true
	for range 4 {
		if _, e := br.Exec(); e != nil && err == nil {
			err = e
		}
	}
	if e := br.QueryRow().Scan(&sealed); errors.Is(e, pgx.ErrNoRows) {
		found = false
	} else if e != nil && err == nil {
		err = e
	}
	if e := br.Close(); e != nil && err == nil {
		err = e
	}
	if err != nil {
		return fmt.Errorf("store: update: %w", err)
	}
	var old []byte
	if found {
		gotName, value, err := k.open(bucket, hidden, sealed)
		if err != nil {
			return err
		}
		if !bytes.Equal(gotName, name) {
			return ErrMismatch
		}
		old = value
	}
	next, err := fn(old, found)
	if err != nil {
		return err
	}
	switch {
	case next == nil && found:
		if _, err := tx.Exec(ctx, kvDeleteSQL, k.s.tenantID, k.s.accountID, bucket, hidden); err != nil {
			return fmt.Errorf("store: update: %w", err)
		}
	case next == nil, found && bytes.Equal(next, old):
		return nil
	default:
		sealedNext, err := k.seal(bucket, name, next)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, kvPutSQL, k.s.tenantID, k.s.accountID, bucket, hidden, sealedNext); err != nil {
			return fmt.Errorf("store: update: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("store: update: %w", err)
	}
	return nil
}
