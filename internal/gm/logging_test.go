package gm

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/comms-broker/gm-runner/internal/logx"
)

func TestLibgmLoggerKeepsOnlyRedactedWarnings(t *testing.T) {
	var buf bytes.Buffer
	zl := newLibgmLogger(logx.New(&buf, slog.LevelDebug))
	zl.Trace().Str("data", "secret message text").Msg("Got event")
	zl.Debug().Str("conversation_id", "77").Msg("Received message")
	zl.Info().Msg("Long polling opened")
	zl.Warn().Str("data", "c2VjcmV0IG1lc3NhZ2UgdGV4dA==").Msg("Got unknown message")
	zl.Error().Err(errors.New("send to +15550100021 failed")).Strs("message_ids", []string{"resp-1"}).Bytes("resp_body", []byte("secret message text")).Msg("Failed to send acks, re-queued for retry")
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("kept %d lines, want 2:\n%s", len(lines), buf.String())
	}
	for _, leak := range []string{"secret", "c2VjcmV0", "resp-1", "15550100021", "conversation_id", "Long polling"} {
		if strings.Contains(buf.String(), leak) {
			t.Fatalf("libgm output leaked %q:\n%s", leak, buf.String())
		}
	}
	var warn, failure map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &warn); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &failure); err != nil {
		t.Fatal(err)
	}
	if warn["level"] != "WARN" || warn["msg"] != "Got unknown message" || warn["component"] != "libgm" || len(warn) != 4 {
		t.Fatalf("warning = %v", warn)
	}
	if failure["level"] != "ERROR" || failure["error"] != "send to [phone] failed" || len(failure) != 5 {
		t.Fatalf("error = %v", failure)
	}
}

func TestLibgmBridgeIgnoresGarbage(t *testing.T) {
	var buf bytes.Buffer
	b := zerologBridge{log: logx.New(&buf, slog.LevelDebug)}
	for _, line := range []string{"not json", `{"level":"info","message":"x"}`, `{"level":"fatal","message":"boom"}`, `{"level":"panic","message":"boom"}`} {
		if n, err := b.Write([]byte(line)); err != nil || n != len(line) {
			t.Fatalf("Write = %d, %v", n, err)
		}
	}
	if got := strings.Count(buf.String(), "\n"); got != 2 {
		t.Fatalf("kept %d lines, want the fatal and panic ones", got)
	}
}
