package keys_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/comms-broker/gm-runner/internal/keys"
)

type vectors struct {
	MasterKey string            `json:"master_key_hex"`
	KeyID     string            `json:"key_id_hex"`
	Subkeys   map[string]string `json:"subkeys_hex"`
	Sealed    []struct {
		Label     string `json:"label"`
		TenantID  string `json:"tenant_id"`
		AccountID string `json:"account_id"`
		Plaintext string `json:"plaintext_hex"`
		Sealed    string `json:"sealed_hex"`
	} `json:"sealed"`
}

func loadVectors(t *testing.T) vectors {
	t.Helper()
	raw, err := os.ReadFile("../../proto/testdata/seal_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v vectors
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	if v.MasterKey == "" || v.KeyID == "" || len(v.Subkeys) != 2 || len(v.Sealed) == 0 {
		t.Fatal("vectors file is incomplete")
	}
	return v
}

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type fakeKMS struct {
	mu       sync.Mutex
	plain    []byte
	err      error
	keyID    string
	wrapped  []byte
	context  map[string]string
	returned []byte
}

func (f *fakeKMS) Decrypt(_ context.Context, kmsKeyID string, ciphertext []byte, ec map[string]string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.keyID, f.wrapped, f.context = kmsKeyID, append([]byte(nil), ciphertext...), ec
	if f.err != nil {
		return nil, f.err
	}
	f.returned = append([]byte(nil), f.plain...)
	return f.returned, nil
}

func TestVectors(t *testing.T) {
	v := loadVectors(t)
	m, err := keys.FromBytes(unhex(t, v.MasterKey))
	if err != nil {
		t.Fatal(err)
	}
	if id := m.KeyID(); hex.EncodeToString(id[:]) != v.KeyID {
		t.Fatalf("key id %x, want %s", id, v.KeyID)
	}
	for _, label := range []string{keys.LabelInboxSeal, keys.LabelDeviceStore} {
		sub, err := m.Subkey(label)
		if err != nil {
			t.Fatal(err)
		}
		if hex.EncodeToString(sub) != v.Subkeys[label] {
			t.Fatalf("%s subkey %x, want %s", label, sub, v.Subkeys[label])
		}
	}
	for _, c := range v.Sealed {
		s, err := m.Sealer(c.Label, c.TenantID, c.AccountID)
		if err != nil {
			t.Fatal(err)
		}
		pt, err := s.Open(unhex(t, c.Sealed))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(pt, unhex(t, c.Plaintext)) {
			t.Fatal("vector opened to the wrong plaintext")
		}
	}
}

func TestUnwrap(t *testing.T) {
	v := loadVectors(t)
	kms := &fakeKMS{plain: unhex(t, v.MasterKey)}
	wrapped := []byte("wrapped-blob")
	m, err := keys.Unwrap(context.Background(), kms, wrapped, "arn:aws:kms:eu-west-1:000000000000:key/k", "ten_0123456789abcdef", "acc_fedcba9876543210")
	if err != nil {
		t.Fatal(err)
	}
	if kms.keyID != "arn:aws:kms:eu-west-1:000000000000:key/k" || !bytes.Equal(kms.wrapped, wrapped) {
		t.Fatal("kms called with the wrong key or ciphertext")
	}
	want := map[string]string{"cb:tenant": "ten_0123456789abcdef", "cb:account": "acc_fedcba9876543210"}
	if fmt.Sprint(kms.context) != fmt.Sprint(want) {
		t.Fatalf("encryption context %v, want %v", kms.context, want)
	}
	if !bytes.Equal(kms.returned, make([]byte, 32)) {
		t.Fatal("kms plaintext was not wiped")
	}
	if id := m.KeyID(); hex.EncodeToString(id[:]) != v.KeyID {
		t.Fatal("unwrapped key has the wrong key id")
	}
}

func TestUnwrapRejects(t *testing.T) {
	boom := errors.New("kms unavailable")
	cases := []struct {
		name    string
		kms     *fakeKMS
		wrapped []byte
		kmsKey  string
		want    error
	}{
		{"short key", &fakeKMS{plain: make([]byte, 31)}, []byte("w"), "k", keys.ErrKeySize},
		{"long key", &fakeKMS{plain: make([]byte, 33)}, []byte("w"), "k", keys.ErrKeySize},
		{"empty key", &fakeKMS{plain: nil}, []byte("w"), "k", keys.ErrKeySize},
		{"kms error", &fakeKMS{err: boom}, []byte("w"), "k", boom},
		{"no wrapped key", &fakeKMS{plain: make([]byte, 32)}, nil, "k", keys.ErrAccountDeleted},
		{"no kms key", &fakeKMS{plain: make([]byte, 32)}, []byte("w"), "", keys.ErrMissingID},
	}
	for _, c := range cases {
		m, err := keys.Unwrap(context.Background(), c.kms, c.wrapped, c.kmsKey, "ten_0123456789abcdef", "acc_fedcba9876543210")
		if !errors.Is(err, c.want) || m != nil {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
		}
	}
}

func TestFromBytesCopies(t *testing.T) {
	v := loadVectors(t)
	raw := unhex(t, v.MasterKey)
	m, err := keys.FromBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	clear(raw)
	sub, err := m.Subkey(keys.LabelInboxSeal)
	if err != nil {
		t.Fatal(err)
	}
	if hex.EncodeToString(sub) != v.Subkeys[keys.LabelInboxSeal] {
		t.Fatal("master shares the caller's buffer")
	}
}

func TestSubkeyLabels(t *testing.T) {
	m, err := keys.FromBytes(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	for _, label := range []string{"", "inbox", "Inbox-seal", "device-store ", "key-id", "commsbroker/v1/inbox-seal"} {
		if _, err := m.Subkey(label); !errors.Is(err, keys.ErrUnknownLabel) {
			t.Errorf("%q: got %v", label, err)
		}
		if _, err := m.Sealer(label, "t", "a"); !errors.Is(err, keys.ErrUnknownLabel) {
			t.Errorf("sealer %q: got %v", label, err)
		}
	}
	if _, err := m.Sealer(keys.LabelLogRedact, "t", "a"); !errors.Is(err, keys.ErrNotSealing) {
		t.Errorf("log-redact sealer: got %v", err)
	}
}

func TestLogRedactSubkey(t *testing.T) {
	v := loadVectors(t)
	master := unhex(t, v.MasterKey)
	m, err := keys.FromBytes(master)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := m.Subkey(keys.LabelLogRedact)
	if err != nil {
		t.Fatal(err)
	}
	if want := rfc5869(master, "commsbroker/v1/log-redact"); !bytes.Equal(sub, want) {
		t.Fatalf("log-redact subkey %x, want %x", sub, want)
	}
	for label, want := range v.Subkeys {
		if got := rfc5869(master, "commsbroker/v1/"+label); hex.EncodeToString(got) != want {
			t.Fatalf("reference HKDF disagrees with the %s vector", label)
		}
	}
}

func rfc5869(ikm []byte, info string) []byte {
	extract := hmac.New(sha256.New, make([]byte, sha256.Size))
	extract.Write(ikm)
	expand := hmac.New(sha256.New, extract.Sum(nil))
	expand.Write([]byte(info))
	expand.Write([]byte{1})
	return expand.Sum(nil)
}

func TestWipe(t *testing.T) {
	m, err := keys.FromBytes(bytes.Repeat([]byte{0x5a}, 32))
	if err != nil {
		t.Fatal(err)
	}
	arr := keys.KeyArray(m)
	m.Wipe()
	if *arr != [32]byte{} {
		t.Fatal("key bytes survive Wipe")
	}
	if _, err := m.Subkey(keys.LabelDeviceStore); !errors.Is(err, keys.ErrWiped) {
		t.Fatalf("got %v", err)
	}
	m.Wipe()
}

func TestConcurrentWipe(t *testing.T) {
	m, err := keys.FromBytes(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				_, _ = m.Subkey(keys.LabelInboxSeal)
			}
		})
	}
	wg.Go(m.Wipe)
	wg.Wait()
}

func TestNothingPrintsKeyBytes(t *testing.T) {
	key := bytes.Repeat([]byte{0xab}, 32)
	m, err := keys.FromBytes(key)
	if err != nil {
		t.Fatal(err)
	}
	type holder struct {
		M  *keys.Master
		m  *keys.Master
		MV keys.Master
		mv keys.Master
	}
	h := holder{M: m, m: m, MV: *m, mv: *m}
	var outputs []string
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%x", "%X", "%q", "%d", "%T"} {
		outputs = append(outputs, fmt.Sprintf(verb, m), fmt.Sprintf(verb, *m), fmt.Sprintf(verb, h), fmt.Sprintf(verb, &h))
	}
	outputs = append(outputs, m.String(), m.GoString())
	for _, x := range []any{m, *m, h} {
		j, err := json.Marshal(x)
		if err != nil {
			t.Fatal(err)
		}
		outputs = append(outputs, string(j))
	}
	txt, err := m.MarshalText()
	if err != nil {
		t.Fatal(err)
	}
	outputs = append(outputs, string(txt))
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("x", "master", m, "holder", h)
	slog.New(slog.NewTextHandler(&buf, nil)).Info("x", "master", m, "holder", h)
	outputs = append(outputs, buf.String())
	for _, o := range outputs {
		if strings.Contains(strings.ToLower(o), "abab") || strings.Contains(o, string(key[:4])) || strings.Contains(o, "171 171") || strings.Contains(o, "171,171") {
			t.Fatalf("key bytes printed: %s", o)
		}
	}
}
