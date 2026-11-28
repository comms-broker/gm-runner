package engine

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"fmt"
	"log/slog"
	"strings"
)

type MediaKind uint8

const (
	MediaUnknown MediaKind = iota
	MediaImage
	MediaVideo
	MediaAudio
	MediaFile
)

const (
	MediaKeySize      = 32
	MaxMediaSize      = int64(1) << 40
	mediaVersion      = 2
	mediaCheckSize    = 8
	maxMediaIDLen     = 1024
	maxMediaMimeLen   = 127
	maxMediaEncodeLen = 1 + 1 + binary.MaxVarintLen64 + 3*binary.MaxVarintLen16 + maxMediaMimeLen + maxMediaIDLen + MediaKeySize + mediaCheckSize
)

func (k MediaKind) String() string {
	switch k {
	case MediaImage:
		return "image"
	case MediaVideo:
		return "video"
	case MediaAudio:
		return "audio"
	case MediaFile:
		return "file"
	}
	return "unknown"
}

func MediaKindFromMime(mime string) MediaKind {
	class, _, _ := strings.Cut(strings.ToLower(mime), "/")
	switch class {
	case "image":
		return MediaImage
	case "video":
		return MediaVideo
	case "audio":
		return MediaAudio
	case "":
		return MediaUnknown
	}
	return MediaFile
}

type Media struct {
	id   string
	key  []byte
	mime string
	size int64
	kind MediaKind
}

func NewMedia(id string, key []byte, mime string, size int64, kind MediaKind) (Media, error) {
	m := Media{id: id, key: bytes.Clone(key), mime: mime, size: size, kind: kind}
	if err := m.validate(); err != nil {
		return Media{}, err
	}
	return m, nil
}

func (m Media) validate() error {
	switch {
	case m.id == "" || len(m.id) > maxMediaIDLen || !printableASCII(m.id):
		return ErrInvalidMedia
	case len(m.key) != MediaKeySize:
		return ErrInvalidMedia
	case len(m.mime) > maxMediaMimeLen || !printableASCII(m.mime):
		return ErrInvalidMedia
	case m.size < 0 || m.size > MaxMediaSize:
		return ErrInvalidMedia
	case m.kind > MediaFile:
		return ErrInvalidMedia
	}
	return nil
}

func printableASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] <= ' ' || s[i] > '~' {
			return false
		}
	}
	return true
}

func (m Media) IsZero() bool         { return m.id == "" }
func (m Media) ID() string           { return m.id }
func (m Media) Key() []byte          { return bytes.Clone(m.key) }
func (m Media) MimeType() string     { return m.mime }
func (m Media) Size() int64          { return m.size }
func (m Media) Kind() MediaKind      { return m.kind }
func (m Media) String() string       { return fmt.Sprintf("media{%s %s %d bytes}", m.kind, m.mime, m.size) }
func (m Media) GoString() string     { return m.String() }
func (m Media) LogValue() slog.Value { return slog.StringValue(m.String()) }

func (m Media) Equal(o Media) bool {
	return m.id == o.id && bytes.Equal(m.key, o.key) && m.mime == o.mime && m.size == o.size && m.kind == o.kind
}

func (m Media) MarshalBinary() ([]byte, error) {
	if err := m.validate(); err != nil {
		return nil, err
	}
	out := make([]byte, 0, maxMediaEncodeLen)
	out = append(out, mediaVersion, byte(m.kind))
	out = binary.AppendUvarint(out, uint64(m.size)) //nolint:gosec // validate bounds size to [0, MaxMediaSize]
	out = appendField(out, []byte(m.mime))
	out = appendField(out, []byte(m.id))
	out = appendField(out, m.key)
	return append(out, mediaCheck(out)...), nil
}

func mediaCheck(b []byte) []byte {
	sum := sha256.Sum256(b)
	return sum[:mediaCheckSize]
}

func appendField(out, field []byte) []byte {
	out = binary.AppendUvarint(out, uint64(len(field)))
	return append(out, field...)
}

func ParseMedia(b []byte) (Media, error) {
	if len(b) < 2+mediaCheckSize || len(b) > maxMediaEncodeLen || b[0] != mediaVersion {
		return Media{}, ErrInvalidMedia
	}
	b, check := b[:len(b)-mediaCheckSize], b[len(b)-mediaCheckSize:]
	if subtle.ConstantTimeCompare(check, mediaCheck(b)) != 1 {
		return Media{}, ErrInvalidMedia
	}
	m := Media{kind: MediaKind(b[1])}
	rest := b[2:]
	size, n := binary.Uvarint(rest)
	if n <= 0 || size > uint64(MaxMediaSize) {
		return Media{}, ErrInvalidMedia
	}
	m.size = int64(size)
	rest = rest[n:]
	var mime, id, key []byte
	var ok bool
	if mime, rest, ok = readField(rest, maxMediaMimeLen); !ok {
		return Media{}, ErrInvalidMedia
	}
	if id, rest, ok = readField(rest, maxMediaIDLen); !ok {
		return Media{}, ErrInvalidMedia
	}
	if key, rest, ok = readField(rest, MediaKeySize); !ok || len(rest) != 0 {
		return Media{}, ErrInvalidMedia
	}
	m.mime, m.id, m.key = string(mime), string(id), bytes.Clone(key)
	if err := m.validate(); err != nil {
		return Media{}, err
	}
	return m, nil
}

func readField(b []byte, limit int) (field, rest []byte, ok bool) {
	l, n := binary.Uvarint(b)
	if n <= 0 || l > uint64(limit) || l > uint64(len(b)-n) { //nolint:gosec // limit and len(b)-n are non-negative
		return nil, nil, false
	}
	end := n + int(l) //nolint:gosec // l is bounded by len(b) above
	return b[n:end], b[end:], true
}

func (m *Media) UnmarshalBinary(b []byte) error {
	v, err := ParseMedia(b)
	if err != nil {
		return err
	}
	*m = v
	return nil
}
