package logx_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/comms-broker/gm-runner/internal/logx"
)

type stringer string

func (s stringer) String() string { return string(s) }

type opaque struct{ secret string }

func decode(t *testing.T, line []byte) map[string]any {
	t.Helper()
	var rec map[string]any
	if err := json.Unmarshal(line, &rec); err != nil {
		t.Fatalf("not JSON: %v: %s", err, line)
	}
	return rec
}

func TestRedact(t *testing.T) {
	tests := []struct{ in, want string }{
		{"chat gm:12345 is open", "chat gm:[redacted] is open"},
		{"participant gm:+15550100021, done", "participant gm:[redacted], done"},
		{"sender GM:mybank", "sender gm:[redacted]"},
		{"number +15550100021 called", "number [phone] called"},
		{"number +1 (555) 010-0021 called", "number [phone] called"},
		{"local 555-010-0021", "local [phone]"},
		{"mail alice@example.com sent", "mail [address] sent"},
		{"retry in 30 seconds after 2 attempts", "retry in 30 seconds after 2 attempts"},
		{"http 503 while polling", "http 503 while polling"},
		{"listen_id 1234", "listen_id 1234"},
		{"invalid \xff utf8", "invalid � utf8"},
	}
	for _, tt := range tests {
		if got := logx.Redact(tt.in); got != tt.want {
			t.Errorf("Redact(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestRedactTruncatesLongValues(t *testing.T) {
	got := logx.Redact(strings.Repeat("é", 1000))
	if len(got) > 520 || !strings.HasSuffix(got, "…") || !strings.HasPrefix(got, "é") {
		t.Fatalf("long value not truncated on a rune boundary: %d bytes", len(got))
	}
}

func TestLoggerRedactsEveryValueKind(t *testing.T) {
	var buf bytes.Buffer
	log := logx.New(&buf, slog.LevelDebug)
	log.Info("delivered to gm:+15550100021",
		slog.String("chat", "gm:4242"),
		slog.Any("err", fmt.Errorf("send to %s failed", "+15550100099")),
		slog.Any("name", stringer("gm:alpha")),
		slog.Any("payload", []byte("message text that must not appear")),
		slog.Any("value", opaque{secret: "+15550100021"}),
		slog.Any("nil", nil),
		slog.Group("g", slog.String("inner", "+15550100077")),
	)
	line := buf.Bytes()
	for _, leak := range []string{"15550100021", "4242", "15550100099", "alpha", "message text", "15550100077"} {
		if bytes.Contains(line, []byte(leak)) {
			t.Fatalf("log line leaks %q: %s", leak, line)
		}
	}
	rec := decode(t, line)
	if rec["msg"] != "delivered to gm:[redacted]" || rec["chat"] != "gm:[redacted]" || rec["payload"] != "[33 bytes]" || rec["value"] != "[logx_test.opaque]" {
		t.Fatalf("unexpected record: %v", rec)
	}
	if rec["err"] != "send to [phone] failed" || rec["name"] != "gm:[redacted]" || rec["nil"] != "null" {
		t.Fatalf("unexpected record: %v", rec)
	}
	if g, _ := rec["g"].(map[string]any); g["inner"] != "[phone]" {
		t.Fatalf("group value not redacted: %v", rec["g"])
	}
}

func TestLoggerHonoursLevelAndUTC(t *testing.T) {
	var buf bytes.Buffer
	log := logx.New(&buf, slog.LevelWarn)
	log.Info("hidden")
	log.Warn("shown", slog.Any("err", errors.New("boom")))
	lines := bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n"))
	if len(lines) != 1 {
		t.Fatalf("got %d lines, want 1: %s", len(lines), buf.String())
	}
	rec := decode(t, lines[0])
	if rec["level"] != "WARN" || rec["msg"] != "shown" || !strings.HasSuffix(rec["time"].(string), "Z") {
		t.Fatalf("unexpected record: %v", rec)
	}
}

func TestNewRejectsNilWriter(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected a panic")
		}
	}()
	logx.New(nil, slog.LevelInfo)
}

func TestDiscard(t *testing.T) {
	logx.Discard().Error("nothing")
}
