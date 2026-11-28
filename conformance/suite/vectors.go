// SPDX-License-Identifier: Apache-2.0

package suite

import (
	"bytes"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

//go:embed schema/runner_fixture.sql
var fixtureSQL string

type sealVectors struct {
	Description string            `json:"description"`
	Master      string            `json:"master_key_hex"`
	KeyID       string            `json:"key_id_hex"`
	Subkeys     map[string]string `json:"subkeys_hex"`
	Sealed      []struct {
		Label     string `json:"label"`
		Tenant    string `json:"tenant_id"`
		Account   string `json:"account_id"`
		Nonce     string `json:"nonce_hex"`
		Plaintext string `json:"plaintext_hex"`
		Sealed    string `json:"sealed_hex"`
	} `json:"sealed"`
	MustFail []struct {
		Reason  string `json:"reason"`
		Label   string `json:"label"`
		Tenant  string `json:"tenant_id"`
		Account string `json:"account_id"`
		Sealed  string `json:"sealed_hex"`
	} `json:"must_fail"`
	DeviceKeys []struct {
		Bucket string `json:"bucket"`
		Plain  string `json:"plaintext_key_hex"`
		Hidden string `json:"hidden_key_hex"`
	} `json:"device_store_keys"`
	WireIDs []struct {
		SendID string `json:"send_id"`
		WA     string `json:"wa"`
		GM     string `json:"gm"`
	} `json:"wire_ids"`
}

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("test vector %q is not hex: %v", s, err)
	}
	return b
}

func checkVectors(t *testing.T, protoDir string) {
	raw, err := os.ReadFile(filepath.Join(protoDir, "testdata", "seal_vectors.json"))
	if err != nil {
		t.Fatalf("read the contract's test vectors: %v", err)
	}
	var v sealVectors
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&v); err != nil {
		t.Fatalf("decode the contract's test vectors: %v", err)
	}
	if v.Master == "" || v.KeyID == "" || v.Subkeys[LabelInboxSeal] == "" || v.Subkeys[LabelDeviceStore] == "" ||
		len(v.Sealed) == 0 || len(v.MustFail) == 0 || len(v.DeviceKeys) == 0 || len(v.WireIDs) == 0 {
		t.Fatalf("the contract's test vectors lack the master key, the key id, the %s or %s subkey, or sealed, must_fail, device_store_keys or wire_ids entries",
			LabelInboxSeal, LabelDeviceStore)
	}
	master := unhex(t, v.Master)
	if got := hex.EncodeToString(KeyID(master)); got != v.KeyID {
		t.Errorf("key id = %s, want %s", got, v.KeyID)
	}
	for label, want := range v.Subkeys {
		if got := hex.EncodeToString(Subkey(master, label)); got != want {
			t.Errorf("subkey %s = %s, want %s", label, got, want)
		}
	}
	for _, s := range v.Sealed {
		plain, want := unhex(t, s.Plaintext), unhex(t, s.Sealed)
		if got := sealWithNonce(master, s.Label, s.Tenant, s.Account, unhex(t, s.Nonce), plain); !bytes.Equal(got, want) {
			t.Errorf("seal %s/%s/%s = %x, want %x", s.Label, s.Tenant, s.Account, got, want)
		}
		got, err := Open(master, s.Label, s.Tenant, s.Account, want)
		if err != nil || !bytes.Equal(got, plain) {
			t.Errorf("open %s/%s/%s = %x, %v; want %x", s.Label, s.Tenant, s.Account, got, err, plain)
		}
	}
	for _, f := range v.MustFail {
		if got, err := Open(master, f.Label, f.Tenant, f.Account, unhex(t, f.Sealed)); err == nil {
			t.Errorf("a sealed value with %s opened to %x", f.Reason, got)
		}
	}
	for _, k := range v.DeviceKeys {
		if got := hex.EncodeToString(HideDeviceKey(master, k.Bucket, unhex(t, k.Plain))); got != k.Hidden {
			t.Errorf("device_store key %s/%s = %s, want %s", k.Bucket, k.Plain, got, k.Hidden)
		}
	}
	for _, w := range v.WireIDs {
		if got := WireID(runnerv1.Channel_CHANNEL_WA, w.SendID); got != w.WA {
			t.Errorf("wa wire id of %s = %s, want %s", w.SendID, got, w.WA)
		}
		if got := WireID(runnerv1.Channel_CHANNEL_GM, w.SendID); got != w.GM {
			t.Errorf("gm wire id of %s = %s, want %s", w.SendID, got, w.GM)
		}
	}
}

func checkFixtureCopy(t *testing.T, protoDir string) {
	want, err := os.ReadFile(filepath.Join(protoDir, "sql", "runner_fixture.sql"))
	if err != nil {
		t.Fatalf("read the contract's SQL fixture: %v", err)
	}
	if fixtureSQL != string(want) {
		t.Errorf("suite/schema/runner_fixture.sql differs from %s: copy it again", filepath.Join(protoDir, "sql", "runner_fixture.sql"))
	}
}
