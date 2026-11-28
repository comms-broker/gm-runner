// Package safego starts goroutines and recovers panics without exposing panic values.
package safego

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"sync/atomic"

	"github.com/comms-broker/gm-runner/internal/metrics"
)

type reporter struct {
	logger *slog.Logger
	panics *metrics.CounterVec
}

var installed atomic.Pointer[reporter]

func Install(logger *slog.Logger, reg *metrics.Registry) {
	if logger == nil || reg == nil {
		panic("safego: Install needs a logger and a registry")
	}
	installed.Store(&reporter{
		logger: logger,
		panics: reg.CounterVec("commsbroker_runner_panics_total", "Panics recovered, by goroutine or handler name.", "name"),
	})
}

func Go(name string, fn func()) {
	go func() {
		// Not Recover: no net/http frame above a goroutine would catch its ErrAbortHandler re-panic.
		defer func() { report(name, recover()) }()
		fn()
	}()
}

func Recover(name string) {
	v := recover() //nolint:revive // Recover is the deferred function, so recover takes effect here
	if err, ok := v.(error); ok && errors.Is(err, http.ErrAbortHandler) {
		panic(v)
	}
	report(name, v)
}

func report(name string, v any) {
	r := installed.Load()
	if v == nil || r == nil {
		return
	}
	stack := debug.Stack()
	r.panics.With(name).Inc()
	r.logger.Error("panic recovered",
		slog.String("event", "panic"),
		slog.String("name", name),
		slog.String("panic_type", fmt.Sprintf("%T", v)),
		slog.String("stack", string(stack)),
	)
}

var ErrPanicked = errors.New("safego: a panic was recovered")

func Call(name string, fn func() error) (err error) {
	defer func() {
		if v := recover(); v != nil {
			report(name, v)
			err = ErrPanicked
		}
	}()
	return fn()
}
