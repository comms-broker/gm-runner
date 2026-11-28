package config

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"strings"
)

const redacted = "[redacted]"

type Secret struct {
	v *string
}

func newSecret(s string) Secret { return Secret{v: &s} }

func (s Secret) Reveal() string {
	if s.v == nil {
		return ""
	}
	return *s.v
}

func (s Secret) String() string { return redacted }

func (s Secret) GoString() string { return redacted }

func (s Secret) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, redacted) }

func (s Secret) MarshalText() ([]byte, error) { return []byte(redacted), nil }

func (s Secret) MarshalJSON() ([]byte, error) { return []byte(`"` + redacted + `"`), nil }

func (s Secret) LogValue() slog.Value { return slog.StringValue(redacted) }

type DatabaseURL struct {
	raw *string
}

func newDatabaseURL(u *url.URL) DatabaseURL {
	s := u.String()
	return DatabaseURL{raw: &s}
}

func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return redacted
	}
	if pw, ok := u.User.Password(); ok && pw != "" {
		u.User = url.UserPassword(u.User.Username(), "xxxxx")
	}
	q := u.Query()
	for key := range q {
		switch strings.ToLower(key) {
		case "password", "sslpassword":
			q.Set(key, "xxxxx")
		}
	}
	u.RawQuery = q.Encode()
	return u.String()
}

func (d DatabaseURL) Reveal() string {
	if d.raw == nil {
		return ""
	}
	return *d.raw
}

func (d DatabaseURL) String() string {
	if d.raw == nil {
		return ""
	}
	return redactURL(*d.raw)
}

func (d DatabaseURL) GoString() string { return d.String() }

func (d DatabaseURL) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, d.String()) }

func (d DatabaseURL) MarshalText() ([]byte, error) { return []byte(d.String()), nil }

func (d DatabaseURL) MarshalJSON() ([]byte, error) { return json.Marshal(d.String()) }

func (d DatabaseURL) LogValue() slog.Value { return slog.StringValue(d.String()) }
