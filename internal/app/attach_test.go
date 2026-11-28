package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/fake"
)

type rpcProbe struct {
	engine.NopNotifier
	ref  *engineRef
	seen chan error
}

func (p rpcProbe) StateChanged(engine.Status) {
	p.seen <- p.ref.Reconnect()
}

type startProbe struct {
	*fake.Client
	ref     *engineRef
	atStart error
}

func (c *startProbe) OnEvent(handler func(engine.Event) bool) func() {
	_, c.atStart = c.ref.FetchMedia(context.Background(), engine.Media{}, engine.MediaLimits{})
	return c.Client.OnEvent(handler)
}

func TestTheStartsEngineStateIsPublishedOnlyOnceRPCsReachTheEngine(t *testing.T) {
	ref := &engineRef{since: time.Now()}
	if err := ref.Connect(); !errors.Is(err, engine.ErrNotStarted) {
		t.Fatalf("Connect before the engine is attached = %v, want ErrNotStarted", err)
	}
	if _, err := ref.FetchMedia(context.Background(), engine.Media{}, engine.MediaLimits{}); !errors.Is(err, engine.ErrNotStarted) {
		t.Fatalf("FetchMedia before the engine is attached = %v, want ErrNotStarted", err)
	}
	client, err := fake.New(nil, fake.Options{Owner: "+15550100010"})
	if err != nil {
		t.Fatal(err)
	}
	probe := rpcProbe{ref: ref, seen: make(chan error, 8)}
	started := &startProbe{Client: client, ref: ref}
	eng, err := engine.New(engine.Options{Client: started, Owner: "+15550100010", Notifier: probe})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(eng.Stop)
	if err := ref.attach(eng, 0); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(started.atStart, engine.ErrInvalidMedia) {
		t.Fatalf("an RPC when Start subscribed to the client answered %v, want the engine's own ErrInvalidMedia", started.atStart)
	}
	select {
	case err := <-probe.seen:
		if !errors.Is(err, engine.ErrNotPaired) {
			t.Fatalf("an RPC at the start's engine.state answered %v, want the engine's own ErrNotPaired", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no engine.state after the start")
	}
}
