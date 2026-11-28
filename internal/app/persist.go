package app

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/metrics"
	"github.com/comms-broker/gm-runner/internal/store"
)

const (
	persistTimeout   = 10 * time.Second
	stateStarts      = "starts"
	stateSendBudget  = "send_budget"
	startWindow      = 10 * time.Minute
	maxStartsStored  = 64
	sessionSaveEvent = "session_saved"
)

type sessionSource interface {
	Session() ([]byte, error)
}

type sessionSaver struct {
	mu     sync.Mutex
	client sessionSource
	kv     *store.KV
	fence  *fence
	log    *slog.Logger
}

func (s *sessionSaver) SessionChanged() {
	if err := s.save(s.fence.ctx, true); err != nil {
		s.log.Error("saving the session failed", slog.String("event", "session_save_failed"), slog.String("error", err.Error()))
	}
}

func (s *sessionSaver) save(parent context.Context, wipeWhenGone bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fence.do(func() error { return s.write(parent, wipeWhenGone) })
}

func (s *sessionSaver) write(parent context.Context, wipeWhenGone bool) error {
	ctx, cancel := context.WithTimeout(parent, persistTimeout)
	defer cancel()
	blob, err := s.client.Session()
	if err != nil {
		return fmt.Errorf("app: read the session: %w", err)
	}
	if blob == nil {
		if !wipeWhenGone {
			return nil
		}
		if err := s.kv.DeleteAll(ctx); err != nil {
			return fmt.Errorf("app: delete the device store: %w", err)
		}
		s.log.Info("session removed, device store emptied", slog.String("event", "device_store_wiped"))
		return nil
	}
	if err := s.kv.Session().Save(ctx, blob); err != nil {
		return fmt.Errorf("app: save the session: %w", err)
	}
	s.log.Debug("session saved", slog.String("event", sessionSaveEvent))
	return nil
}

func recordStart(ctx context.Context, state *store.State, now time.Time) (int, error) {
	recent := 0
	err := state.Update(ctx, stateStarts, func(old []byte, ok bool) ([]byte, error) {
		var starts []int64
		if ok {
			if err := json.Unmarshal(old, &starts); err != nil {
				starts = nil
			}
		}
		cutoff := now.Add(-startWindow).UnixMilli()
		starts = slices.DeleteFunc(starts, func(ms int64) bool { return ms <= cutoff || ms > now.UnixMilli() })
		recent = len(starts)
		starts = append(starts, now.UnixMilli())
		if len(starts) > maxStartsStored {
			starts = starts[len(starts)-maxStartsStored:]
		}
		return json.Marshal(starts)
	})
	if err != nil {
		return 0, fmt.Errorf("app: record the start: %w", err)
	}
	return recent, nil
}

type observer struct {
	log      *slog.Logger
	pairings *metrics.CounterVec
	logouts  *metrics.Counter
}

func newObserver(log *slog.Logger, reg *metrics.Registry) *observer {
	return &observer{
		log:      log,
		pairings: reg.CounterVec("commsbroker_runner_pairings_total", "Pairing attempts that ended, by result.", "result"),
		logouts:  reg.Counter("commsbroker_runner_logout_failures_total", "Failed attempts to unpair the session at Google."),
	}
}

func (o *observer) StateChanged(st engine.Status) {
	o.log.Info("engine state", slog.String("event", "engine_state"), slog.String("state", string(st.State)), slog.String("reason", string(st.Reason)), slog.Bool("paired", st.Paired))
}

func (o *observer) PairingSucceeded(string) {
	o.pairings.With("succeeded").Inc()
	o.log.Info("pairing succeeded", slog.String("event", "pairing_succeeded"))
}

func (o *observer) PairingRejected(reason engine.RejectReason) {
	o.pairings.With(string(reason)).Inc()
	o.log.Warn("pairing rejected", slog.String("event", "pairing_rejected"), slog.String("reason", string(reason)))
}

func (o *observer) LogoutFailed(attempt int) {
	o.logouts.Inc()
	o.log.Warn("unpairing at Google failed, retrying", slog.String("event", "logout_failed"), slog.Int("attempt", attempt))
}
