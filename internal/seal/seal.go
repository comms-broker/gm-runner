// Package seal implements the contract's sealed-value format and device-store key hiding.
package seal

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"log/slog"
)

const (
	Version    = 0x01
	KeySize    = 32
	KeyIDSize  = 4
	NonceSize  = 12
	TagSize    = 16
	HeaderSize = 1 + KeyIDSize + NonceSize
	Overhead   = HeaderSize + TagSize
)

var (
	ErrTooShort = errors.New("seal: sealed value too short")
	ErrVersion  = errors.New("seal: unknown sealed value version")
	ErrKeyID    = errors.New("seal: sealed under another key")
	ErrAuth     = errors.New("seal: authentication failed")
	ErrKeySize  = errors.New("seal: subkey must be 32 bytes")
	ErrLabel    = errors.New("seal: label, tenant id and account id must be non-empty and free of NUL bytes")
)

type material struct {
	aead  cipher.AEAD
	hmac  *[KeySize]byte
	keyID [KeyIDSize]byte
	ad    []byte
	label string
	nonce func([]byte) error
}

type Sealer struct {
	m *material
}

func New(subkey []byte, keyID [KeyIDSize]byte, label, tenantID, accountID string) (*Sealer, error) {
	if len(subkey) != KeySize {
		return nil, ErrKeySize
	}
	for _, part := range []string{label, tenantID, accountID} {
		if part == "" || containsNUL(part) {
			return nil, ErrLabel
		}
	}
	block, err := aes.NewCipher(subkey)
	if err != nil {
		return nil, fmt.Errorf("seal: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("seal: %w", err)
	}
	ad := make([]byte, 0, len(label)+len(tenantID)+len(accountID)+2)
	ad = append(ad, label...)
	ad = append(ad, 0)
	ad = append(ad, tenantID...)
	ad = append(ad, 0)
	ad = append(ad, accountID...)
	return &Sealer{m: &material{
		aead:  aead,
		hmac:  (*[KeySize]byte)(append([]byte(nil), subkey...)),
		keyID: keyID,
		ad:    ad,
		label: label,
		nonce: randomNonce,
	}}, nil
}

func randomNonce(b []byte) error {
	_, err := io.ReadFull(rand.Reader, b)
	return err
}

func containsNUL(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == 0 {
			return true
		}
	}
	return false
}

func (s *Sealer) Label() string { return s.m.label }

func (s *Sealer) KeyID() [KeyIDSize]byte { return s.m.keyID }

func (s *Sealer) Seal(plaintext []byte) ([]byte, error) {
	out := make([]byte, HeaderSize, Overhead+len(plaintext))
	out[0] = Version
	copy(out[1:], s.m.keyID[:])
	if err := s.m.nonce(out[1+KeyIDSize : HeaderSize]); err != nil {
		return nil, fmt.Errorf("seal: nonce: %w", err)
	}
	return s.m.aead.Seal(out, out[1+KeyIDSize:HeaderSize], plaintext, s.m.ad), nil
}

func (s *Sealer) Open(sealed []byte) ([]byte, error) {
	if len(sealed) < Overhead {
		return nil, ErrTooShort
	}
	if sealed[0] != Version {
		return nil, ErrVersion
	}
	if subtle.ConstantTimeCompare(sealed[1:1+KeyIDSize], s.m.keyID[:]) != 1 {
		return nil, ErrKeyID
	}
	plaintext, err := s.m.aead.Open(nil, sealed[1+KeyIDSize:HeaderSize], sealed[HeaderSize:], s.m.ad)
	if err != nil {
		return nil, ErrAuth
	}
	if plaintext == nil {
		plaintext = []byte{}
	}
	return plaintext, nil
}

func (s *Sealer) LookupKey(bucket string, name []byte) []byte {
	mac := hmac.New(sha256.New, s.m.hmac[:])
	mac.Write([]byte(bucket))
	mac.Write([]byte{0})
	mac.Write(name)
	return mac.Sum(nil)
}

const redacted = "seal.Sealer(redacted)"

func (Sealer) String() string { return redacted }

func (Sealer) GoString() string { return redacted }

func (Sealer) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, redacted) }

func (Sealer) LogValue() slog.Value { return slog.StringValue(redacted) }

func (Sealer) MarshalJSON() ([]byte, error) { return []byte(`"` + redacted + `"`), nil }

func (Sealer) MarshalText() ([]byte, error) { return []byte(redacted), nil }
