package app

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/comms-broker/gm-runner/internal/inbox"
	"github.com/comms-broker/gm-runner/internal/metrics"
)

func TestInboxRefusalsAndDropsAreCountedByReason(t *testing.T) {
	reg := metrics.NewRegistry()
	m := newInboxMetrics(reg, slog.New(slog.DiscardHandler))
	m.Refused(inbox.ReasonBacklogFull)
	m.Refused(inbox.ReasonBacklogFull)
	m.Refused(inbox.ReasonStoreError)
	m.Dropped(inbox.ReasonTooLarge)
	var b strings.Builder
	if err := reg.WriteText(&b); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`commsbroker_runner_ingest_refused_total{reason="backlog_full"} 2`,
		`commsbroker_runner_ingest_refused_total{reason="store_error"} 1`,
		`commsbroker_runner_ingest_refused_total{reason="too_large"} 1`,
	} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("metrics lack %s:\n%s", want, b.String())
		}
	}
}
