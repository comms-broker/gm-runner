package engine_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/comms-broker/gm-runner/internal/engine"
)

var testKey = bytes.Repeat([]byte{0xab}, engine.MediaKeySize)

func TestMediaRoundTrip(t *testing.T) {
	m, err := engine.NewMedia("AbC-123_xyz", testKey, "image/jpeg", 12345, engine.MediaImage)
	if err != nil {
		t.Fatal(err)
	}
	b, err := m.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if b[0] != 2 || len(b) > 72+len("AbC-123_xyz")+len("image/jpeg") {
		t.Fatalf("encoding is not compact or not versioned: %d bytes, version %d", len(b), b[0])
	}
	back, err := engine.ParseMedia(b)
	if err != nil || !back.Equal(m) {
		t.Fatalf("ParseMedia = %v, %v", back, err)
	}
	var viaIface engine.Media
	if err := viaIface.UnmarshalBinary(b); err != nil || !viaIface.Equal(m) {
		t.Fatalf("UnmarshalBinary = %v", err)
	}
	if back.ID() != "AbC-123_xyz" || !bytes.Equal(back.Key(), testKey) || back.MimeType() != "image/jpeg" || back.Size() != 12345 || back.Kind() != engine.MediaImage {
		t.Fatal("accessors disagree with the input")
	}
	k := back.Key()
	k[0] = 0
	if !bytes.Equal(back.Key(), testKey) {
		t.Fatal("Key exposes the internal slice")
	}
}

func TestMediaValidation(t *testing.T) {
	for _, tt := range []struct {
		name string
		id   string
		key  []byte
		mime string
		size int64
		kind engine.MediaKind
	}{
		{"empty id", "", testKey, "", 1, engine.MediaFile},
		{"id with space", "a b", testKey, "", 1, engine.MediaFile},
		{"long id", strings.Repeat("a", 1025), testKey, "", 1, engine.MediaFile},
		{"short key", "a", testKey[:16], "", 1, engine.MediaFile},
		{"negative size", "a", testKey, "", -1, engine.MediaFile},
		{"huge size", "a", testKey, "", engine.MaxMediaSize + 1, engine.MediaFile},
		{"bad mime", "a", testKey, "image/\n", 1, engine.MediaFile},
		{"bad kind", "a", testKey, "", 1, engine.MediaKind(9)},
	} {
		if _, err := engine.NewMedia(tt.id, tt.key, tt.mime, tt.size, tt.kind); err == nil {
			t.Fatalf("%s: NewMedia accepted an invalid descriptor", tt.name)
		}
	}
	if _, err := (engine.Media{}).MarshalBinary(); err == nil {
		t.Fatal("a zero descriptor marshalled")
	}
	for _, b := range [][]byte{nil, {1}, {2, 1, 0, 0, 1, 'a', 32}, {1, 1, 0, 0, 1, 'a', 31}} {
		if _, err := engine.ParseMedia(b); err == nil {
			t.Fatalf("ParseMedia(%v) accepted garbage", b)
		}
	}
	good, _ := engine.NewMedia("a", testKey, "", 0, engine.MediaFile)
	enc, _ := good.MarshalBinary()
	if _, err := engine.ParseMedia(append(enc, 0)); err == nil {
		t.Fatal("trailing bytes were accepted")
	}
	var m engine.Media
	if err := m.UnmarshalBinary(enc[:len(enc)-1]); err == nil {
		t.Fatal("a truncated encoding was accepted")
	}
}

func TestMediaRefusesEveryCorruptedByte(t *testing.T) {
	m, _ := engine.NewMedia("media-1", testKey, "image/png", 77, engine.MediaImage)
	enc, _ := m.MarshalBinary()
	for i := range enc {
		for _, flip := range []byte{0x01, 0x80} {
			bad := bytes.Clone(enc)
			bad[i] ^= flip
			if got, err := engine.ParseMedia(bad); err == nil {
				t.Fatalf("byte %d of %d flipped with %#x still parses as %v", i, len(enc), flip, got)
			}
		}
	}
	legacy := append([]byte{1}, enc[1:len(enc)-8]...)
	if _, err := engine.ParseMedia(legacy); err == nil {
		t.Fatal("a version 1 descriptor without its check was accepted")
	}
}

func TestMediaNeverRevealsKeyOrID(t *testing.T) {
	m, _ := engine.NewMedia("secret-media-id", testKey, "image/png", 9, engine.MediaImage)
	var logged bytes.Buffer
	slog.New(slog.NewJSONHandler(&logged, nil)).Info("x", slog.Any("media", m))
	att := engine.Attachment{Kind: engine.MediaImage, Media: m}
	js, _ := json.Marshal(att)
	for _, s := range []string{fmt.Sprint(m), fmt.Sprintf("%v %+v %#v %s", m, m, m, m), fmt.Sprintf("%+v %#v", att, att), logged.String(), string(js)} {
		if strings.Contains(s, "secret-media-id") || strings.Contains(s, "ab ab") || strings.Contains(s, "171 171") || strings.Contains(strings.ToLower(s), "q6ur") {
			t.Fatalf("descriptor leaked: %s", s)
		}
	}
	if att.Pending() || !(engine.Attachment{}).Pending() {
		t.Fatal("Pending is wrong")
	}
}

func TestMediaKind(t *testing.T) {
	for mime, want := range map[string]engine.MediaKind{"image/png": engine.MediaImage, "VIDEO/mp4": engine.MediaVideo, "audio/ogg": engine.MediaAudio, "application/pdf": engine.MediaFile, "text/vcard": engine.MediaFile, "": engine.MediaUnknown} {
		if got := engine.MediaKindFromMime(mime); got != want {
			t.Fatalf("MediaKindFromMime(%q) = %v, want %v", mime, got, want)
		}
	}
	for k, want := range map[engine.MediaKind]string{engine.MediaImage: "image", engine.MediaVideo: "video", engine.MediaAudio: "audio", engine.MediaFile: "file", engine.MediaUnknown: "unknown"} {
		if k.String() != want {
			t.Fatalf("%d.String() = %q", k, k.String())
		}
	}
}

func FuzzParseMedia(f *testing.F) {
	good, _ := engine.NewMedia("media-1", testKey, "image/png", 77, engine.MediaImage)
	enc, _ := good.MarshalBinary()
	f.Add(enc)
	f.Add([]byte{})
	f.Add([]byte{2, 4, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01})
	f.Add(append([]byte{2, 1, 0x80, 0x00}, enc[3:]...))
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := engine.ParseMedia(b)
		if err != nil {
			if !m.IsZero() {
				t.Fatal("a failed parse returned a descriptor")
			}
			return
		}
		again, err := m.MarshalBinary()
		if err != nil {
			t.Fatalf("a parsed descriptor does not re-encode: %v", err)
		}
		back, err := engine.ParseMedia(again)
		if err != nil || !back.Equal(m) {
			t.Fatalf("re-encoding changed the descriptor: %v", err)
		}
		if len(again) > len(b) {
			t.Fatalf("canonical encoding (%d bytes) is longer than the input (%d bytes)", len(again), len(b))
		}
	})
}
