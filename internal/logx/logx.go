// Package logx builds structured JSON loggers on log/slog whose every value passes through a redactor for phone numbers, addresses and chat identifiers.
package logx

import (
	"crypto/hmac"
	"crypto/sha256"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"regexp"
	"strings"
	"sync/atomic"
	"unicode/utf8"
)

const (
	maxValueBytes = 512
	redactedID    = "gm:[redacted]"
	redactedRaw   = "[redacted]"
	idPrefix      = "gm:"
	tagPrefix     = "#"
	tagBytes      = 8
	redactedPhone = "[phone]"
	redactedEmail = "[address]"
)

var (
	canonicalID = regexp.MustCompile(`(?i)\bgm:[^\s"',;)\]}]+`)
	email       = regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}`)
	phone       = regexp.MustCompile(`\+?\(?\d(?:[\d\s().-]{4,}\d)`)
	digitRun    = regexp.MustCompile(`\d`)
	redactKey   atomic.Pointer[[]byte]
)

func SetRedactKey(key []byte) {
	if len(key) == 0 {
		redactKey.Store(nil)
		return
	}
	k := append([]byte(nil), key...)
	redactKey.Store(&k)
}

func ID(id string) string {
	if tag, ok := tagOf(id); ok {
		return tag
	}
	return redactedRaw
}

func tagOf(id string) (string, bool) {
	key := redactKey.Load()
	if key == nil {
		return "", false
	}
	mac := hmac.New(sha256.New, *key)
	mac.Write([]byte(id))
	sum := mac.Sum(nil)[:tagBytes]
	out := make([]byte, 0, len(tagPrefix)+2*tagBytes)
	out = append(out, tagPrefix...)
	for _, b := range sum {
		out = append(out, 'a'+b>>4, 'a'+b&0x0f)
	}
	return string(out), true
}

func redactCanonical(m string) string {
	id := idPrefix + m[len(idPrefix):]
	if tag, ok := tagOf(id); ok {
		return idPrefix + tag
	}
	return redactedID
}

func New(w io.Writer, level slog.Leveler) *slog.Logger {
	if w == nil {
		panic("logx: New needs a writer")
	}
	return slog.New(NewHandler(w, level))
}

func NewHandler(w io.Writer, level slog.Leveler) slog.Handler {
	return slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level, ReplaceAttr: replaceAttr})
}

func Discard() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

func Redact(s string) string {
	s = strings.ToValidUTF8(s, "�")
	s = canonicalID.ReplaceAllStringFunc(s, redactCanonical)
	s = email.ReplaceAllString(s, redactedEmail)
	s = phone.ReplaceAllStringFunc(s, func(m string) string {
		if len(digitRun.FindAllStringIndex(m, -1)) < 5 {
			return m
		}
		return redactedPhone
	})
	if len(s) > maxValueBytes {
		cut := maxValueBytes
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut--
		}
		s = s[:cut] + "…"
	}
	return s
}

func replaceAttr(groups []string, a slog.Attr) slog.Attr {
	v := a.Value
	switch {
	case len(groups) == 0 && a.Key == slog.TimeKey && v.Kind() == slog.KindTime:
		return slog.Time(slog.TimeKey, v.Time().UTC())
	case len(groups) == 0 && a.Key == slog.LevelKey:
		return a
	case v.Kind() == slog.KindString:
		return slog.String(a.Key, Redact(v.String()))
	case v.Kind() == slog.KindAny:
		return slog.String(a.Key, render(v.Any()))
	}
	return a
}

func render(v any) (s string) {
	if v == nil {
		return "null"
	}
	defer func() {
		if recover() != nil {
			s = typeName(v)
		}
	}()
	b := reflect.ValueOf(v)
	if b.Kind() == reflect.Pointer && !b.IsNil() {
		b = b.Elem()
	}
	if b.Kind() == reflect.Slice && b.Type().Elem().Kind() == reflect.Uint8 {
		return fmt.Sprintf("[%d bytes]", b.Len())
	}
	switch x := v.(type) {
	case error:
		return Redact(x.Error())
	case fmt.Stringer:
		if _, generated := reflect.TypeOf(v).MethodByName("ProtoReflect"); generated {
			return typeName(v)
		}
		return Redact(x.String())
	}
	return typeName(v)
}

func typeName(v any) string { return fmt.Sprintf("[%T]", v) }
