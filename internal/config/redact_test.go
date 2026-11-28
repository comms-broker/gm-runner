package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

const queryPass = "query-secret-9"

func leakyConfig(t *testing.T) Config {
	t.Helper()
	return parse(t, with(map[string]string{
		"CB_DATABASE_URL": testDBURL + "&password=" + queryPass + "&sslpassword=" + queryPass,
		"CB_ENGINE":       "fake",
		"CB_FAKE_SCRIPT":  `{"text":"private message text"}`,
	}))
}

func assertClean(t *testing.T, what, out string) {
	t.Helper()
	for _, secret := range []string{testToken, testPass, queryPass, testNumber, "private message text"} {
		if strings.Contains(out, secret) {
			t.Errorf("%s leaks %q: %s", what, secret, out)
		}
	}
	if strings.Contains(out, "dG9r") {
		t.Errorf("%s leaks base64 of the token: %s", what, out)
	}
}

type holder struct {
	Public   Config
	private  Config
	Secret   Secret
	Database DatabaseURL
}

func TestConfigNeverPrintsSecrets(t *testing.T) {
	c := leakyConfig(t)
	h := holder{Public: c, private: c, Secret: c.RunnerToken(), Database: c.DatabaseURL()}
	values := map[string]any{
		"config":         c,
		"pointer":        &c,
		"slice":          []Config{c},
		"map":            map[string]Config{"k": c},
		"holder":         h,
		"holder pointer": &h,
		"token":          c.RunnerToken(),
		"database":       c.DatabaseURL(),
		"token pointer":  func() *Secret { s := c.RunnerToken(); return &s }(),
	}
	for name, v := range values {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%d", "%x", "%q", "%T %v", "%10.3v"} {
			assertClean(t, name+" "+verb, fmt.Sprintf(verb, v))
		}
		assertClean(t, name+" Sprint", fmt.Sprint(v))
		assertClean(t, name+" Sprintln", fmt.Sprintln(v))
		assertClean(t, name+" Errorf", fmt.Errorf("wrapped: %v", v).Error())
	}
}

func TestSecretFormsAreRedacted(t *testing.T) {
	c := leakyConfig(t)
	if got := fmt.Sprintf("%v|%+v|%#v|%s", c.RunnerToken(), c.RunnerToken(), c.RunnerToken(), c.RunnerToken()); got != strings.Repeat("[redacted]|", 3)+"[redacted]" {
		t.Fatalf("token formats: %s", got)
	}
	db := c.DatabaseURL().String()
	for _, want := range []string{"postgres://runner:xxxxx@db.internal:5432/gm", "sslmode=disable"} {
		if !strings.Contains(db, want) {
			t.Fatalf("redacted URL %q lacks %q", db, want)
		}
	}
	if fmt.Sprintf("%v %+v %#v %s", c.DatabaseURL(), c.DatabaseURL(), c.DatabaseURL(), c.DatabaseURL()) != strings.TrimSpace(strings.Repeat(db+" ", 4)) {
		t.Fatal("database URL formats differ from String")
	}
	if c.DatabaseURL().Reveal() == db || !strings.Contains(c.DatabaseURL().Reveal(), testPass) {
		t.Fatal("Reveal must return the original URL")
	}
}

func TestConfigJSONRedacts(t *testing.T) {
	c := leakyConfig(t)
	for name, v := range map[string]any{
		"value":   c,
		"pointer": &c,
		"nested":  struct{ Config Config }{c},
		"fields": struct {
			T Secret
			D DatabaseURL
		}{c.RunnerToken(), c.DatabaseURL()},
		"map": map[string]any{"cfg": c, "token": c.RunnerToken()},
	} {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		assertClean(t, "json "+name, string(raw))
		if !json.Valid(raw) {
			t.Fatalf("%s: invalid JSON %s", name, raw)
		}
	}
	raw, _ := json.Marshal(c)
	var back map[string]any
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if back["runner_token"] != "[redacted]" || back["tenant_id"] != testTenant || back["engine"] != "fake" {
		t.Fatalf("view = %v", back)
	}
	indented, err := json.MarshalIndent(c, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	assertClean(t, "json indent", string(indented))
	text, err := c.MarshalText()
	if err != nil {
		t.Fatal(err)
	}
	assertClean(t, "text", string(text))
}

func TestConfigSlogRedacts(t *testing.T) {
	c := leakyConfig(t)
	handlers := map[string]func(*bytes.Buffer) slog.Handler{
		"json": func(b *bytes.Buffer) slog.Handler { return slog.NewJSONHandler(b, nil) },
		"text": func(b *bytes.Buffer) slog.Handler { return slog.NewTextHandler(b, nil) },
	}
	for name, mk := range handlers {
		var buf bytes.Buffer
		log := slog.New(mk(&buf)).With("cfg", c)
		log.Info("started", "config", c, "pointer", &c, "token", c.RunnerToken(), "database", c.DatabaseURL(), slog.Any("any", c), slog.Group("g", slog.Any("cfg", c)))
		log.Info("again", "config", c.LogValue())
		out := buf.String()
		assertClean(t, "slog "+name, out)
		if !strings.Contains(out, testTenant) || !strings.Contains(out, "[redacted]") {
			t.Fatalf("slog %s lost the non-secret fields: %s", name, out)
		}
	}
	fields := c.LogValue().Group()
	for _, a := range fields {
		assertClean(t, "attr "+a.Key, a.Value.String())
	}
}

func TestConfigStringKeepsOperationalFields(t *testing.T) {
	c := leakyConfig(t)
	s := c.String()
	for _, want := range []string{testTenant, testAccount, "db.internal", "eu-west-1", "inline JSON"} {
		if !strings.Contains(s, want) {
			t.Errorf("String lacks %q: %s", want, s)
		}
	}
}

func TestRedactURLFailsClosed(t *testing.T) {
	if got := redactURL("postgres://u:" + testPass + "@h/%zz"); got != "[redacted]" {
		t.Fatalf("redactURL of an unparseable URL = %q", got)
	}
}
