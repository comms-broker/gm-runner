// Package keys unwraps the account key with KMS and derives its key id and subkeys.
package keys

import (
	"context"
	"crypto/hkdf"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"

	"github.com/comms-broker/gm-runner/internal/seal"
)

const (
	LabelInboxSeal   = "inbox-seal"
	LabelDeviceStore = "device-store"
	LabelLogRedact   = "log-redact"

	ContextTenant  = "cb:tenant"
	ContextAccount = "cb:account"

	infoPrefix = "commsbroker/v1/"
	infoKeyID  = "commsbroker/v1/key-id"
)

var (
	ErrKeySize        = errors.New("keys: account key must be 32 bytes")
	ErrUnknownLabel   = errors.New("keys: unknown subkey label")
	ErrNotSealing     = errors.New("keys: this subkey does not seal values")
	ErrWiped          = errors.New("keys: account key has been wiped")
	ErrAccountDeleted = errors.New("keys: the account has no wrapped key: it is being deleted")
	ErrMissingID      = errors.New("keys: kms key id, tenant id and account id are required")
)

type Decrypter interface {
	Decrypt(ctx context.Context, kmsKeyID string, ciphertext []byte, encryptionContext map[string]string) ([]byte, error)
}

type secret struct {
	mu    sync.RWMutex
	key   *[seal.KeySize]byte
	keyID [seal.KeyIDSize]byte
}

type Master struct {
	s *secret
}

func Unwrap(ctx context.Context, kms Decrypter, wrapped []byte, kmsKeyID, tenantID, accountID string) (*Master, error) {
	if len(wrapped) == 0 {
		return nil, ErrAccountDeleted
	}
	if kmsKeyID == "" || tenantID == "" || accountID == "" {
		return nil, ErrMissingID
	}
	plain, err := kms.Decrypt(ctx, kmsKeyID, wrapped, map[string]string{
		ContextTenant:  tenantID,
		ContextAccount: accountID,
	})
	if err != nil {
		return nil, fmt.Errorf("keys: kms decrypt: %w", err)
	}
	defer clear(plain)
	return FromBytes(plain)
}

func FromBytes(key []byte) (*Master, error) {
	if len(key) != seal.KeySize {
		return nil, ErrKeySize
	}
	k := new([seal.KeySize]byte)
	copy(k[:], key)
	id, err := hkdf.Key(sha256.New, k[:], nil, infoKeyID, seal.KeyIDSize)
	if err != nil {
		clear(k[:])
		return nil, fmt.Errorf("keys: derive key id: %w", err)
	}
	return &Master{s: &secret{key: k, keyID: [seal.KeyIDSize]byte(id)}}, nil
}

func (m *Master) KeyID() [seal.KeyIDSize]byte {
	return m.s.keyID
}

func (m *Master) Subkey(label string) ([]byte, error) {
	switch label {
	case LabelInboxSeal, LabelDeviceStore, LabelLogRedact:
	default:
		return nil, ErrUnknownLabel
	}
	m.s.mu.RLock()
	defer m.s.mu.RUnlock()
	if m.s.key == nil {
		return nil, ErrWiped
	}
	sub, err := hkdf.Key(sha256.New, m.s.key[:], nil, infoPrefix+label, seal.KeySize)
	if err != nil {
		return nil, fmt.Errorf("keys: derive subkey: %w", err)
	}
	return sub, nil
}

func (m *Master) Sealer(label, tenantID, accountID string) (*seal.Sealer, error) {
	if label == LabelLogRedact {
		return nil, ErrNotSealing
	}
	sub, err := m.Subkey(label)
	if err != nil {
		return nil, err
	}
	defer clear(sub)
	return seal.New(sub, m.KeyID(), label, tenantID, accountID)
}

func (m *Master) Wipe() {
	m.s.mu.Lock()
	defer m.s.mu.Unlock()
	if m.s.key != nil {
		clear(m.s.key[:])
		m.s.key = nil
	}
}

const redacted = "keys.Master(redacted)"

func (Master) String() string { return redacted }

func (Master) GoString() string { return redacted }

func (Master) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, redacted) }

func (Master) LogValue() slog.Value { return slog.StringValue(redacted) }

func (Master) MarshalJSON() ([]byte, error) { return []byte(`"` + redacted + `"`), nil }

func (Master) MarshalText() ([]byte, error) { return []byte(redacted), nil }
