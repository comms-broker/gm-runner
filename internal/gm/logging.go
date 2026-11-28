package gm

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/rs/zerolog"
)

type zerologBridge struct{ log *slog.Logger }

type zerologLine struct {
	Level   string `json:"level"`
	Message string `json:"message"`
	Error   string `json:"error"`
}

func newLibgmLogger(log *slog.Logger) zerolog.Logger {
	return zerolog.New(zerologBridge{log: log}).Level(zerolog.WarnLevel)
}

func (b zerologBridge) Write(p []byte) (int, error) {
	line, ok := parseLine(p)
	if !ok {
		return len(p), nil
	}
	level := slog.LevelWarn
	switch line.Level {
	case zerolog.LevelWarnValue:
	case zerolog.LevelErrorValue, zerolog.LevelFatalValue, zerolog.LevelPanicValue:
		level = slog.LevelError
	default:
		return len(p), nil
	}
	attrs := []slog.Attr{slog.String("component", "libgm")}
	if line.Error != "" {
		attrs = append(attrs, slog.String("error", line.Error))
	}
	b.log.LogAttrs(context.Background(), level, line.Message, attrs...)
	return len(p), nil
}

func parseLine(p []byte) (zerologLine, bool) {
	var line zerologLine
	err := json.Unmarshal(p, &line)
	return line, err == nil
}
