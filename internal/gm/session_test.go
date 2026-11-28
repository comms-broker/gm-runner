package gm

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

func pairedAuth() *libgm.AuthData {
	auth := libgm.NewAuthData()
	auth.Browser = &gmproto.Device{UserID: 1, SourceID: "browser-source", Network: "Bugle"}
	auth.Mobile = &gmproto.Device{UserID: 2, SourceID: "mobile-source", Network: "Bugle"}
	auth.TachyonAuthToken = []byte("token")
	auth.TachyonExpiry = time.Now().Add(24 * time.Hour).UTC()
	auth.TachyonTTL = (24 * time.Hour).Microseconds()
	return auth
}

func TestSessionRoundTrip(t *testing.T) {
	auth := pairedAuth()
	b, err := encodeSession(auth, []string{selfNumber})
	if err != nil {
		t.Fatal(err)
	}
	back, numbers, err := decodeSession(b)
	if err != nil {
		t.Fatalf("decodeSession: %v", err)
	}
	if len(numbers) != 1 || numbers[0] != selfNumber {
		t.Fatalf("numbers = %v", numbers)
	}
	if string(back.TachyonAuthToken) != "token" || back.Browser.GetSourceID() != "browser-source" || back.Mobile.GetSourceID() != "mobile-source" {
		t.Fatal("auth data did not survive")
	}
	if string(back.RequestCrypto.AESKey) != string(auth.RequestCrypto.AESKey) || back.RefreshKey.D == nil {
		t.Fatal("keys did not survive")
	}
	if b, err := encodeSession(nil, nil); b != nil || err != nil {
		t.Fatalf("encodeSession(nil) = %q, %v", b, err)
	}
}

func TestDecodeSessionRejects(t *testing.T) {
	mutate := func(fn func(*sessionBlob)) []byte {
		blob := sessionBlob{Version: sessionVersion, Auth: pairedAuth(), Numbers: []string{selfNumber}}
		fn(&blob)
		b, err := json.Marshal(blob)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	cases := map[string][]byte{
		"not json":        []byte("{"),
		"wrong version":   mutate(func(b *sessionBlob) { b.Version = 2 }),
		"no auth":         mutate(func(b *sessionBlob) { b.Auth = nil }),
		"no browser":      mutate(func(b *sessionBlob) { b.Auth.Browser = nil }),
		"no mobile":       mutate(func(b *sessionBlob) { b.Auth.Mobile = nil }),
		"no token":        mutate(func(b *sessionBlob) { b.Auth.TachyonAuthToken = nil }),
		"bad number":      mutate(func(b *sessionBlob) { b.Numbers = []string{"5550100010"} }),
		"no request keys": mutate(func(b *sessionBlob) { b.Auth.RequestCrypto = nil }),
	}
	for name, b := range cases {
		if _, _, err := decodeSession(b); !errors.Is(err, ErrBadSession) {
			t.Fatalf("%s: decodeSession = %v", name, err)
		}
	}
}

func TestMergeNumbers(t *testing.T) {
	got, changed := mergeNumbers([]string{selfNumber}, []string{selfNumber, "+1 555 010 0011", "junk", ""})
	if !changed || len(got) != 2 || got[1] != "+15550100011" {
		t.Fatalf("mergeNumbers = %v, %v", got, changed)
	}
	if _, changed := mergeNumbers(got, []string{selfNumber}); changed {
		t.Fatal("a known number counted as a change")
	}
	var many []string
	for i := range 20 {
		many = append(many, "+1555010"+string(rune('0'+i%10))+string(rune('0'+i/10))+"00")
	}
	if got, _ := mergeNumbers(nil, many); len(got) != maxNumbers {
		t.Fatalf("merged %d numbers, want the cap %d", len(got), maxNumbers)
	}
}
