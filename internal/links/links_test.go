package links_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/links"
)

type memStore struct {
	mu      sync.Mutex
	last    map[string]string
	calls   int
	lastErr error
	swapErr error
}

func newMemStore() *memStore { return &memStore{last: map[string]string{}} }

func (s *memStore) Last(_ context.Context, participant string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.lastErr != nil {
		return "", s.lastErr
	}
	return s.last[participant], nil
}

func (s *memStore) Swap(_ context.Context, participant, conversation string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.swapErr != nil {
		return "", false, s.swapErr
	}
	prev := s.last[participant]
	if prev == conversation {
		return prev, false, nil
	}
	s.last[participant] = conversation
	return prev, true, nil
}

func (s *memStore) set(participant, conversation string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.last[participant] = conversation
}

func (s *memStore) get(participant string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.last[participant]
}

func (s *memStore) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func chat(t testing.TB, conv string) engine.ChatID {
	t.Helper()
	c, err := engine.NewChatID(conv)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func participant(t testing.TB, raw string) engine.ParticipantID {
	t.Helper()
	p, err := engine.ParticipantFromAddress(raw)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func direct(t testing.TB, conv, other string) engine.Conversation {
	return engine.Conversation{Chat: chat(t, conv), Participants: []engine.Participant{
		{ID: participant(t, "+15550100009"), Self: true},
		{ID: participant(t, other), Name: "Alice"},
	}}
}

func observe(t *testing.T, d *links.Detector, c engine.Conversation) *runnerv1.IdentityLink {
	t.Helper()
	ch, err := d.Observe(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Commit(context.Background(), ch); err != nil {
		t.Fatal(err)
	}
	if ch == nil {
		return nil
	}
	return ch.Identity
}

func want(from, to string) *runnerv1.IdentityLink {
	return &runnerv1.IdentityLink{FromId: from, ToId: to, Source: "rcs_fallback"}
}

func TestLinkOncePerChange(t *testing.T) {
	store := newMemStore()
	d := links.New(store)
	steps := []struct {
		conv string
		want *runnerv1.IdentityLink
	}{
		{"sms-1", nil},
		{"sms-1", nil},
		{"rcs-2", want("gm:sms-1", "gm:rcs-2")},
		{"rcs-2", nil},
		{"sms-1", want("gm:rcs-2", "gm:sms-1")},
		{"sms-1", nil},
	}
	for i, s := range steps {
		got := observe(t, d, direct(t, s.conv, "+15550100001"))
		if !proto.Equal(got, s.want) {
			t.Fatalf("step %d: got %v, want %v", i, got, s.want)
		}
	}
	if got := store.get("gm:+15550100001"); got != "sms-1" {
		t.Fatalf("store holds %q", got)
	}
}

func TestLinkAcrossRestart(t *testing.T) {
	store := newMemStore()
	if got := observe(t, links.New(store), direct(t, "sms-1", "+15550100001")); got != nil {
		t.Fatal(got)
	}
	if got := observe(t, links.New(store), direct(t, "sms-1", "+15550100001")); got != nil {
		t.Fatalf("restart repeated nothing new but got %v", got)
	}
	if got := observe(t, links.New(store), direct(t, "rcs-2", "+15550100001")); !proto.Equal(got, want("gm:sms-1", "gm:rcs-2")) {
		t.Fatalf("got %v", got)
	}
	if got := observe(t, links.New(store), direct(t, "rcs-2", "+15550100001")); got != nil {
		t.Fatalf("link repeated after restart: %v", got)
	}
}

func TestObserveDoesNotPersist(t *testing.T) {
	store := newMemStore()
	observe(t, links.New(store), direct(t, "sms-1", "+15550100001"))
	ch, err := links.New(store).Observe(context.Background(), direct(t, "rcs-2", "+15550100001"))
	if err != nil || ch == nil || !proto.Equal(ch.Identity, want("gm:sms-1", "gm:rcs-2")) {
		t.Fatalf("got %v, %v", ch, err)
	}
	if got := store.get("gm:+15550100001"); got != "sms-1" {
		t.Fatalf("observe persisted %q before the link was written", got)
	}
	again, err := links.New(store).Observe(context.Background(), direct(t, "rcs-2", "+15550100001"))
	if err != nil || again == nil || !proto.Equal(again.Identity, want("gm:sms-1", "gm:rcs-2")) {
		t.Fatalf("link lost after a crash before commit: %v, %v", again, err)
	}
}

func TestSwapFailureKeepsLink(t *testing.T) {
	store := newMemStore()
	d := links.New(store)
	observe(t, d, direct(t, "sms-1", "+15550100001"))
	ch, err := d.Observe(context.Background(), direct(t, "rcs-2", "+15550100001"))
	if err != nil || ch == nil {
		t.Fatalf("got %v, %v", ch, err)
	}
	boom := errors.New("db down")
	store.swapErr = boom
	if err := d.Commit(context.Background(), ch); !errors.Is(err, boom) {
		t.Fatalf("commit error %v", err)
	}
	store.swapErr = nil
	if got := observe(t, d, direct(t, "rcs-2", "+15550100001")); !proto.Equal(got, want("gm:sms-1", "gm:rcs-2")) {
		t.Fatalf("link lost after a failed swap: %v", got)
	}
	if got := observe(t, d, direct(t, "rcs-2", "+15550100001")); got != nil {
		t.Fatalf("link repeated after commit: %v", got)
	}
}

func TestContactsAreIndependent(t *testing.T) {
	d := links.New(newMemStore())
	observe(t, d, direct(t, "a-1", "+15550100001"))
	observe(t, d, direct(t, "b-1", "+15550100002"))
	if got := observe(t, d, direct(t, "b-1", "+15550100002")); got != nil {
		t.Fatal(got)
	}
	if got := observe(t, d, direct(t, "a-2", "+15550100001")); !proto.Equal(got, want("gm:a-1", "gm:a-2")) {
		t.Fatal(got)
	}
}

func TestNoLinkWithoutPhone(t *testing.T) {
	me := engine.Participant{ID: participant(t, "+15550100009"), Self: true}
	alice := engine.Participant{ID: participant(t, "+15550100001")}
	tests := []struct {
		name string
		c    engine.Conversation
	}{
		{"group", engine.Conversation{Chat: chat(t, "g"), Group: true, Participants: []engine.Participant{me, alice}}},
		{"participant without phone", engine.Conversation{Chat: chat(t, "d"), Participants: []engine.Participant{me, {ID: participant(t, "bob@example.org")}}}},
		{"participant without id", engine.Conversation{Chat: chat(t, "d"), Participants: []engine.Participant{me, {Name: "x"}}}},
		{"only self", engine.Conversation{Chat: chat(t, "d"), Participants: []engine.Participant{me}}},
		{"no participants", engine.Conversation{Chat: chat(t, "d")}},
		{"no chat", engine.Conversation{Participants: []engine.Participant{me, alice}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newMemStore()
			d := links.New(store)
			for range 2 {
				if got := observe(t, d, tt.c); got != nil {
					t.Fatal(got)
				}
			}
			if store.callCount() != 0 {
				t.Fatalf("store called %d times", store.callCount())
			}
		})
	}
}

func TestGroupWithSameMemberNeverLinks(t *testing.T) {
	store := newMemStore()
	d := links.New(store)
	observe(t, d, direct(t, "d-1", "+15550100001"))
	g := direct(t, "g-1", "+15550100001")
	g.Group = true
	if got := observe(t, d, g); got != nil {
		t.Fatal(got)
	}
	if got := observe(t, d, direct(t, "d-1", "+15550100001")); got != nil {
		t.Fatal(got)
	}
}

func TestStoreFailureIsReturned(t *testing.T) {
	store := newMemStore()
	boom := errors.New("db down")
	store.lastErr = boom
	ch, err := links.New(store).Observe(context.Background(), direct(t, "sms-1", "+15550100001"))
	if !errors.Is(err, boom) || ch != nil {
		t.Fatalf("got %v, %v", ch, err)
	}
}

func TestFirstSightingIsRemembered(t *testing.T) {
	store := newMemStore()
	d := links.New(store)
	ch, err := d.Observe(context.Background(), direct(t, "a", "+15550100001"))
	if err != nil || ch == nil || ch.Identity != nil {
		t.Fatalf("first sighting got %v, %v", ch, err)
	}
	if err := d.Commit(context.Background(), ch); err != nil {
		t.Fatal(err)
	}
	if got := store.get("gm:+15550100001"); got != "a" {
		t.Fatalf("store holds %q", got)
	}
	if ch, _ := d.Observe(context.Background(), direct(t, "a", "+15550100001")); ch != nil {
		t.Fatalf("unchanged conversation yields %v", ch)
	}
}

func TestCorruptPreviousIsReplacedWithoutLink(t *testing.T) {
	store := newMemStore()
	store.set("gm:+15550100001", "bad id with spaces")
	d := links.New(store)
	if got := observe(t, d, direct(t, "b", "+15550100001")); got != nil {
		t.Fatal(got)
	}
	if got := store.get("gm:+15550100001"); got != "b" {
		t.Fatalf("store holds %q", got)
	}
	if err := d.Commit(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentObserve(t *testing.T) {
	store := newMemStore()
	d := links.New(store)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			number := fmt.Sprintf("+1555%07d", g)
			for i := range 200 {
				ch, err := d.Observe(context.Background(), direct(t, fmt.Sprintf("c-%d", i%3), number))
				if err == nil {
					err = d.Commit(context.Background(), ch)
				}
				if err != nil {
					t.Error(err)
					return
				}
			}
			if got := store.get("gm:" + number); got != "c-1" {
				t.Errorf("%s holds %q", number, got)
			}
		})
	}
	wg.Wait()
}
