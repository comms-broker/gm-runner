package app

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/fake"
	"github.com/comms-broker/gm-runner/internal/inbox"
	"github.com/comms-broker/gm-runner/internal/links"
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

type plainSealer struct{}

func (plainSealer) Seal(plain []byte) ([]byte, error) { return plain, nil }

type failingAppender struct{}

func (failingAppender) AppendInbox(context.Context, []byte) error {
	return errors.New("the inbox insert failed")
}

type noChats struct{}

func (noChats) Last(context.Context, string) (string, error) { return "", nil }

func (noChats) Swap(context.Context, string, string) (string, bool, error) { return "", false, nil }

func TestEachRefusedEventAddsOneToIngestRefusedTotal(t *testing.T) {
	const owner = "+15550100010"
	reg := metrics.NewRegistry()
	im := newInboxMetrics(reg, slog.New(slog.DiscardHandler))
	f := newFence(time.Now, time.Minute)
	w, err := inbox.New(inbox.Options{Sealer: plainSealer{}, Appender: failingAppender{}, Links: links.New(noChats{}), Metrics: im, Timeout: InboxTimeout, Context: f.ctx})
	if err != nil {
		t.Fatal(err)
	}
	var refusals atomic.Int64
	composed := f.sink(w.Handle, im.Fenced)
	sink := func(ev engine.Event) bool {
		if composed(ev) {
			return true
		}
		refusals.Add(1)
		return false
	}
	one := 1
	client, err := fake.New(&fake.Script{Paired: true, IntervalMS: &one, Steps: []fake.Step{
		{Conversation: &fake.ConversationStep{ID: "880031", Participants: []fake.ParticipantStep{{Address: "+15550100031"}}}},
		{Message: &fake.MessageStep{Chat: "880031", ID: "m1", From: "+15550100031", Text: "hello"}},
	}}, fake.Options{Owner: owner})
	if err != nil {
		t.Fatal(err)
	}
	eng, err := engine.New(engine.Options{Client: client, Owner: owner, Sink: sink, Metrics: reg})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Disconnect)
	if err := eng.Start(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	waitRefusals := func(n int64) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for refusals.Load() < n {
			if time.Now().After(deadline) {
				t.Fatalf("%d refusals, want %d", refusals.Load(), n)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	waitRefusals(1)
	f.close(context.Background())
	waitRefusals(2)
	eng.Stop()
	var b strings.Builder
	if err := reg.WriteText(&b); err != nil {
		t.Fatal(err)
	}
	sum := 0.0
	byReason := map[string]float64{}
	for line := range strings.Lines(b.String()) {
		name, rest, ok := strings.Cut(strings.TrimSpace(line), `commsbroker_runner_ingest_refused_total{reason="`)
		if !ok || name != "" {
			continue
		}
		reason, value, _ := strings.Cut(rest, `"} `)
		v, err := strconv.ParseFloat(value, 64)
		if err != nil {
			t.Fatalf("parse %q: %v", line, err)
		}
		byReason[reason] += v
		sum += v
	}
	if got := float64(refusals.Load()); sum != got {
		t.Errorf("ingest_refused_total sums to %v over %v for %v refused events", sum, byReason, got)
	}
	if byReason[inbox.ReasonStoreError] == 0 || byReason[reasonFenced] == 0 {
		t.Errorf("ingest_refused_total by reason = %v, want store_error and fenced", byReason)
	}
}
