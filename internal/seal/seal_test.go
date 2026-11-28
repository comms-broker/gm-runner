package seal_test

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"testing/quick"

	"github.com/comms-broker/gm-runner/internal/seal"
)

type hexBytes []byte

func (h *hexBytes) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := hex.DecodeString(s)
	if err != nil {
		return err
	}
	*h = v
	return nil
}

type vectors struct {
	KeyID   hexBytes            `json:"key_id_hex"`
	Subkeys map[string]hexBytes `json:"subkeys_hex"`
	Sealed  []struct {
		Label     string   `json:"label"`
		TenantID  string   `json:"tenant_id"`
		AccountID string   `json:"account_id"`
		Nonce     hexBytes `json:"nonce_hex"`
		Plaintext hexBytes `json:"plaintext_hex"`
		Sealed    hexBytes `json:"sealed_hex"`
	} `json:"sealed"`
	MustFail []struct {
		Reason    string   `json:"reason"`
		Label     string   `json:"label"`
		TenantID  string   `json:"tenant_id"`
		AccountID string   `json:"account_id"`
		Sealed    hexBytes `json:"sealed_hex"`
	} `json:"must_fail"`
	DeviceStoreKeys []struct {
		Bucket    string   `json:"bucket"`
		Plaintext hexBytes `json:"plaintext_key_hex"`
		Hidden    hexBytes `json:"hidden_key_hex"`
	} `json:"device_store_keys"`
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
	if len(v.Sealed) == 0 || len(v.MustFail) == 0 || len(v.DeviceStoreKeys) == 0 || len(v.KeyID) != 4 {
		t.Fatal("vectors file is incomplete")
	}
	return v
}

func (v vectors) keyID() [4]byte {
	return [4]byte(v.KeyID)
}

func newSealer(t testing.TB, subkey []byte, keyID [4]byte, label, tenant, account string) *seal.Sealer {
	t.Helper()
	s, err := seal.New(subkey, keyID, label, tenant, account)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestSealedVectors(t *testing.T) {
	v := loadVectors(t)
	for i, c := range v.Sealed {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			s := newSealer(t, v.Subkeys[c.Label], v.keyID(), c.Label, c.TenantID, c.AccountID)
			got, err := seal.SealWithNonce(s, c.Nonce, c.Plaintext)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, c.Sealed) {
				t.Fatalf("sealed\n got %x\nwant %x", got, []byte(c.Sealed))
			}
			opened, err := s.Open(c.Sealed)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(opened, c.Plaintext) {
				t.Fatalf("opened %x, want %x", opened, []byte(c.Plaintext))
			}
		})
	}
}

func TestMustFailVectors(t *testing.T) {
	v := loadVectors(t)
	for _, c := range v.MustFail {
		t.Run(c.Reason, func(t *testing.T) {
			s := newSealer(t, v.Subkeys[c.Label], v.keyID(), c.Label, c.TenantID, c.AccountID)
			if pt, err := s.Open(c.Sealed); err == nil {
				t.Fatalf("opened to %x", pt)
			}
		})
	}
}

func TestMustFailReasons(t *testing.T) {
	v := loadVectors(t)
	want := map[string]error{
		"tag altered":                      seal.ErrAuth,
		"unknown version byte":             seal.ErrVersion,
		"key id does not match the master": seal.ErrKeyID,
		"shorter than the 33-byte minimum": seal.ErrTooShort,
	}
	for _, c := range v.MustFail {
		w, ok := want[c.Reason]
		if !ok {
			continue
		}
		s := newSealer(t, v.Subkeys[c.Label], v.keyID(), c.Label, c.TenantID, c.AccountID)
		if _, err := s.Open(c.Sealed); !errors.Is(err, w) {
			t.Errorf("%s: got %v, want %v", c.Reason, err, w)
		}
	}
}

func TestLookupKeyVectors(t *testing.T) {
	v := loadVectors(t)
	s := newSealer(t, v.Subkeys["device-store"], v.keyID(), "device-store", "ten_0123456789abcdef", "acc_fedcba9876543210")
	for _, c := range v.DeviceStoreKeys {
		if got := s.LookupKey(c.Bucket, c.Plaintext); !bytes.Equal(got, c.Hidden) {
			t.Errorf("%s: got %x, want %x", c.Bucket, got, []byte(c.Hidden))
		}
	}
}

func TestLookupKeyIgnoresAdditionalData(t *testing.T) {
	v := loadVectors(t)
	a := newSealer(t, v.Subkeys["device-store"], v.keyID(), "device-store", "ten_0123456789abcdef", "acc_fedcba9876543210")
	b := newSealer(t, v.Subkeys["device-store"], v.keyID(), "device-store", "ten_0000000000000000", "acc_00000000000000a1")
	if !bytes.Equal(a.LookupKey("x", []byte("y")), b.LookupKey("x", []byte("y"))) {
		t.Fatal("lookup key depends on more than the subkey")
	}
	if bytes.Equal(a.LookupKey("ab", []byte("c")), a.LookupKey("a", []byte("bc"))) {
		t.Fatal("bucket and name are not separated")
	}
}

func TestNewRejectsBadInput(t *testing.T) {
	key := make([]byte, 32)
	cases := []struct {
		name                   string
		key                    []byte
		label, tenant, account string
		want                   error
	}{
		{"short key", key[:31], "l", "t", "a", seal.ErrKeySize},
		{"long key", append(key, 0), "l", "t", "a", seal.ErrKeySize},
		{"empty label", key, "", "t", "a", seal.ErrLabel},
		{"empty tenant", key, "l", "", "a", seal.ErrLabel},
		{"empty account", key, "l", "t", "", seal.ErrLabel},
		{"nul in tenant", key, "l", "t\x00x", "a", seal.ErrLabel},
	}
	for _, c := range cases {
		if _, err := seal.New(c.key, [4]byte{}, c.label, c.tenant, c.account); !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
		}
	}
}

func TestSealUsesFreshNonces(t *testing.T) {
	s := newSealer(t, bytes.Repeat([]byte{7}, 32), [4]byte{1, 2, 3, 4}, "inbox-seal", "t", "a")
	seen := map[string]bool{}
	for range 64 {
		out, err := s.Seal([]byte("same"))
		if err != nil {
			t.Fatal(err)
		}
		n := string(out[5:17])
		if seen[n] {
			t.Fatal("nonce repeated")
		}
		seen[n] = true
	}
}

func TestSealerDoesNotPrintKey(t *testing.T) {
	key := bytes.Repeat([]byte{0xab}, 32)
	s := newSealer(t, key, [4]byte{}, "device-store", "t", "a")
	type holder struct {
		S  *seal.Sealer
		s  *seal.Sealer
		SV seal.Sealer
		sv seal.Sealer
	}
	h := holder{S: s, s: s, SV: *s, sv: *s}
	var outputs []string
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%x", "%X", "%q", "%d"} {
		outputs = append(outputs, fmt.Sprintf(verb, s), fmt.Sprintf(verb, h), fmt.Sprintf(verb, &h))
	}
	j, err := json.Marshal(h)
	if err != nil {
		t.Fatal(err)
	}
	outputs = append(outputs, string(j))
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("x", "sealer", s, "holder", h)
	slog.New(slog.NewTextHandler(&buf, nil)).Info("x", "sealer", s, "holder", h)
	outputs = append(outputs, buf.String())
	for _, o := range outputs {
		if strings.Contains(strings.ToLower(o), "abab") || strings.Contains(o, string(key[:4])) || strings.Contains(o, "171 171") {
			t.Fatalf("key bytes printed: %s", o)
		}
	}
}

func quickSealers(t *testing.T) (*seal.Sealer, *seal.Sealer, *seal.Sealer, *seal.Sealer) {
	key := bytes.Repeat([]byte{1}, 32)
	other := bytes.Repeat([]byte{2}, 32)
	id := [4]byte{9, 9, 9, 9}
	return newSealer(t, key, id, "inbox-seal", "ten_a", "acc_a"),
		newSealer(t, key, id, "inbox-seal", "ten_a", "acc_b"),
		newSealer(t, other, id, "inbox-seal", "ten_a", "acc_a"),
		newSealer(t, key, id, "device-store", "ten_a", "acc_a")
}

func TestPropertyRoundTrip(t *testing.T) {
	s, _, _, _ := quickSealers(t)
	f := func(pt []byte) bool {
		out, err := s.Seal(pt)
		if err != nil || len(out) != len(pt)+seal.Overhead || out[0] != seal.Version {
			return false
		}
		back, err := s.Open(out)
		return err == nil && bytes.Equal(back, pt)
	}
	if err := quick.Check(f, nil); err != nil {
		t.Fatal(err)
	}
}

func TestPropertyTamperingFails(t *testing.T) {
	s, _, _, _ := quickSealers(t)
	f := func(pt []byte, pos uint16, bit uint8) bool {
		out, err := s.Seal(pt)
		if err != nil {
			return false
		}
		i := int(pos) % len(out)
		out[i] ^= 1 << (bit % 8)
		_, err = s.Open(out)
		return err != nil
	}
	if err := quick.Check(f, nil); err != nil {
		t.Fatal(err)
	}
}

func TestPropertyTruncationFails(t *testing.T) {
	s, _, _, _ := quickSealers(t)
	f := func(pt []byte, cut uint16) bool {
		out, err := s.Seal(pt)
		if err != nil {
			return false
		}
		n := int(cut) % len(out)
		_, err = s.Open(out[:n])
		return err != nil
	}
	if err := quick.Check(f, nil); err != nil {
		t.Fatal(err)
	}
}

func TestPropertyOtherContextFails(t *testing.T) {
	s, otherAccount, otherKey, otherLabel := quickSealers(t)
	f := func(pt []byte) bool {
		out, err := s.Seal(pt)
		if err != nil {
			return false
		}
		for _, o := range []*seal.Sealer{otherAccount, otherKey, otherLabel} {
			if _, err := o.Open(out); err == nil {
				return false
			}
		}
		return true
	}
	if err := quick.Check(f, nil); err != nil {
		t.Fatal(err)
	}
}

func FuzzOpen(f *testing.F) {
	key := bytes.Repeat([]byte{3}, 32)
	s, err := seal.New(key, [4]byte{1, 2, 3, 4}, "inbox-seal", "ten_x", "acc_x")
	if err != nil {
		f.Fatal(err)
	}
	good, err := s.Seal([]byte("seed"))
	if err != nil {
		f.Fatal(err)
	}
	f.Add(good)
	f.Add([]byte{})
	f.Add(good[:32])
	f.Fuzz(func(t *testing.T, in []byte) {
		pt, err := s.Open(in)
		if err != nil {
			return
		}
		again, err := seal.SealWithNonce(s, in[5:17], pt)
		if err != nil || !bytes.Equal(again, in) {
			t.Fatalf("opened a value the sealer would not produce")
		}
	})
}

func FuzzRoundTrip(f *testing.F) {
	key := bytes.Repeat([]byte{4}, 32)
	s, err := seal.New(key, [4]byte{4, 3, 2, 1}, "device-store", "ten_y", "acc_y")
	if err != nil {
		f.Fatal(err)
	}
	f.Add([]byte("hello"))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, pt []byte) {
		out, err := s.Seal(pt)
		if err != nil {
			t.Fatal(err)
		}
		back, err := s.Open(out)
		if err != nil || !bytes.Equal(back, pt) {
			t.Fatalf("round trip failed: %v", err)
		}
	})
}
