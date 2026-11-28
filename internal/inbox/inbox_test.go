package inbox_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/inbox"
	"github.com/comms-broker/gm-runner/internal/links"
)

var sealPrefix = []byte("sealed:")

type fakeSealer struct {
	mu       sync.Mutex
	err      error
	overhead int
	calls    int
}

func (s *fakeSealer) Seal(plain []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.err != nil {
		return nil, s.err
	}
	out := append(bytes.Clone(sealPrefix), plain...)
	return append(out, make([]byte, s.overhead)...), nil
}

type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	sleeps []time.Duration
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	c.sleeps = append(c.sleeps, d)
	ch := make(chan time.Time, 1)
	ch <- c.now
	return ch
}

func (c *fakeClock) slept() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Duration(nil), c.sleeps...)
}

type fakeAppender struct {
	mu      sync.Mutex
	rows    [][]byte
	calls   int
	failAt  map[int]error
	always  error
	block   bool
	entered chan struct{}
}

func (a *fakeAppender) AppendInbox(ctx context.Context, payload []byte) error {
	a.mu.Lock()
	a.calls++
	call, block, entered := a.calls, a.block, a.entered
	err := a.failAt[call]
	if a.always != nil {
		err = a.always
	}
	a.mu.Unlock()
	if block {
		if entered != nil {
			entered <- struct{}{}
		}
		<-ctx.Done()
		return ctx.Err()
	}
	if err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.rows = append(a.rows, bytes.Clone(payload))
	return nil
}

func (a *fakeAppender) envelopes(t testing.TB) []*runnerv1.InboxEnvelope {
	t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]*runnerv1.InboxEnvelope, 0, len(a.rows))
	for _, row := range a.rows {
		plain, ok := bytes.CutPrefix(row, sealPrefix)
		if !ok {
			t.Fatal("row was not sealed")
		}
		env := &runnerv1.InboxEnvelope{}
		if err := proto.Unmarshal(plain, env); err != nil {
			t.Fatal(err)
		}
		out = append(out, env)
	}
	return out
}

type fakeMetrics struct {
	mu      sync.Mutex
	refused map[string]int
	dropped map[string]int
}

func newMetrics() *fakeMetrics {
	return &fakeMetrics{refused: map[string]int{}, dropped: map[string]int{}}
}

func (m *fakeMetrics) Refused(r string) { m.mu.Lock(); m.refused[r]++; m.mu.Unlock() }
func (m *fakeMetrics) Dropped(r string) { m.mu.Lock(); m.dropped[r]++; m.mu.Unlock() }

func (m *fakeMetrics) assert(t testing.TB, refused, dropped map[string]int) {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	if fmt.Sprint(m.refused) != fmt.Sprint(refused) || fmt.Sprint(m.dropped) != fmt.Sprint(dropped) {
		t.Fatalf("refused %v dropped %v, want %v and %v", m.refused, m.dropped, refused, dropped)
	}
}

type memStore struct {
	mu      sync.Mutex
	last    map[string]string
	err     error
	swapErr error
}

func (s *memStore) Last(_ context.Context, p string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return "", s.err
	}
	return s.last[p], nil
}

func (s *memStore) Swap(_ context.Context, p, c string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.swapErr != nil {
		return "", false, s.swapErr
	}
	prev := s.last[p]
	if prev == c {
		return prev, false, nil
	}
	s.last[p] = c
	return prev, true, nil
}

type rig struct {
	w        *inbox.Writer
	clock    *fakeClock
	sealer   *fakeSealer
	appender *fakeAppender
	metrics  *fakeMetrics
	store    *memStore
}

func newRig(t testing.TB, timeout time.Duration) *rig {
	t.Helper()
	r := &rig{
		sealer:   &fakeSealer{},
		appender: &fakeAppender{failAt: map[int]error{}},
		metrics:  newMetrics(),
		store:    &memStore{last: map[string]string{}},
		clock:    &fakeClock{now: time.Unix(1_700_000_000, 0)},
	}
	w, err := inbox.New(inbox.Options{Sealer: r.sealer, Appender: r.appender, Links: links.New(r.store), Metrics: r.metrics, Clock: r.clock, Timeout: timeout})
	if err != nil {
		t.Fatal(err)
	}
	r.w = w
	return r
}

func chat(t testing.TB, conv string) engine.ChatID {
	t.Helper()
	c, err := engine.NewChatID(conv)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func party(t testing.TB, raw string) engine.ParticipantID {
	t.Helper()
	p, err := engine.ParticipantFromAddress(raw)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func message(t testing.TB, id string, attachments int) engine.Message {
	m := engine.Message{Chat: chat(t, "42"), ID: id, Sender: party(t, "+15550100001"), Text: "hi " + id}
	for range attachments {
		m.Attachments = append(m.Attachments, engine.Attachment{Kind: engine.MediaImage, MimeType: "image/png", Size: 1})
	}
	return m
}

func direct(t testing.TB, conv string) engine.Conversation {
	return engine.Conversation{Chat: chat(t, conv), Participants: []engine.Participant{
		{ID: party(t, "+15550100009"), Self: true},
		{ID: party(t, "+15550100001"), Name: "Alice"},
	}}
}

func ids(envs []*runnerv1.InboxEnvelope) []string {
	out := make([]string, 0, len(envs))
	for _, env := range envs {
		switch e := env.GetEvent().(type) {
		case *runnerv1.InboxEnvelope_Message:
			out = append(out, e.Message.GetId())
		case *runnerv1.InboxEnvelope_Identity:
			out = append(out, "link:"+e.Identity.GetFromId()+">"+e.Identity.GetToId())
		case *runnerv1.InboxEnvelope_Contact:
			out = append(out, "contact:"+e.Contact.GetUser())
		case *runnerv1.InboxEnvelope_Group:
			out = append(out, "group:"+e.Group.GetChat())
		}
	}
	return out
}

func assertIDs(t testing.TB, a *fakeAppender, want ...string) {
	t.Helper()
	if got := strings.Join(ids(a.envelopes(t)), " "); got != strings.Join(want, " ") {
		t.Fatalf("rows %q, want %q", got, strings.Join(want, " "))
	}
}

func TestNewRequiresDependencies(t *testing.T) {
	ok := inbox.Options{Sealer: &fakeSealer{}, Appender: &fakeAppender{}, Links: links.New(&memStore{}), Timeout: time.Second}
	if w, err := inbox.New(ok); err != nil || w == nil {
		t.Fatalf("valid options refused: %v", err)
	}
	for name, mutate := range map[string]func(*inbox.Options){
		"sealer":   func(o *inbox.Options) { o.Sealer = nil },
		"appender": func(o *inbox.Options) { o.Appender = nil },
		"links":    func(o *inbox.Options) { o.Links = nil },
		"timeout":  func(o *inbox.Options) { o.Timeout = 0 },
	} {
		o := ok
		mutate(&o)
		if w, err := inbox.New(o); err == nil || w != nil {
			t.Fatalf("missing %s accepted", name)
		}
	}
}

func TestWritesMessage(t *testing.T) {
	r := newRig(t, time.Second)
	if !r.w.Handle(message(t, "1", 0)) {
		t.Fatal("refused")
	}
	envs := r.appender.envelopes(t)
	if len(envs) != 1 || envs[0].GetV() != 1 || envs[0].GetMessage().GetText() != "hi 1" || envs[0].GetMessage().GetChat() != "gm:42" {
		t.Fatalf("rows %v", envs)
	}
	r.metrics.assert(t, map[string]int{}, map[string]int{})
}

func TestWritesEveryDataKind(t *testing.T) {
	r := newRig(t, time.Second)
	alice := party(t, "+15550100001")
	group := engine.Conversation{Chat: chat(t, "77"), Group: true, Name: "G", Participants: []engine.Participant{{ID: alice}}}
	for _, ev := range []engine.Event{
		engine.Edit{Chat: chat(t, "42"), ID: "1", Sender: alice, Text: "e", Fingerprint: "ff"},
		engine.Revoke{Chat: chat(t, "42"), ID: "1", Sender: alice},
		group,
	} {
		if !r.w.Handle(ev) {
			t.Fatalf("%T refused", ev)
		}
	}
	rev := strconv.FormatInt(r.clock.Now().UnixNano(), 36)
	assertIDs(t, r.appender, "1~ff~"+rev, "1~revoke", "group:gm:77")
}

func TestAttachmentsInOrder(t *testing.T) {
	r := newRig(t, time.Second)
	if !r.w.Handle(message(t, "9", 3)) {
		t.Fatal("refused")
	}
	assertIDs(t, r.appender, "9", "9.2", "9.3")
	if r.w.Partial() != 0 {
		t.Fatal("completed event left partial state")
	}
}

func TestNonDataEventsPass(t *testing.T) {
	r := newRig(t, time.Second)
	for _, ev := range []engine.Event{engine.Connected{Epoch: 1}, engine.PairingQR{Payload: "x"}, nil} {
		if !r.w.Handle(ev) {
			t.Fatalf("%T refused", ev)
		}
	}
	if r.appender.calls != 0 || r.sealer.calls != 0 {
		t.Fatal("non-data event written")
	}
}

func TestInvalidIsDropped(t *testing.T) {
	r := newRig(t, time.Second)
	if !r.w.Handle(engine.Message{Chat: chat(t, "42"), ID: "1"}) {
		t.Fatal("invalid event refused instead of dropped")
	}
	if r.appender.calls != 0 {
		t.Fatal("invalid event written")
	}
	r.metrics.assert(t, map[string]int{}, map[string]int{inbox.ReasonInvalid: 1})
}

func TestConversationYieldingNothing(t *testing.T) {
	r := newRig(t, time.Second)
	c := engine.Conversation{Chat: chat(t, "5"), Participants: []engine.Participant{{ID: party(t, "bob@example.org")}}}
	if !r.w.Handle(c) || r.appender.calls != 0 {
		t.Fatal("nameless direct conversation wrote a row or was refused")
	}
	r.metrics.assert(t, map[string]int{}, map[string]int{})
}

func TestLinkWrittenBeforeConversation(t *testing.T) {
	r := newRig(t, time.Second)
	if !r.w.Handle(direct(t, "sms-1")) || !r.w.Handle(direct(t, "rcs-2")) || !r.w.Handle(direct(t, "rcs-2")) {
		t.Fatal("refused")
	}
	assertIDs(t, r.appender,
		"contact:gm:+15550100001",
		"link:gm:sms-1>gm:rcs-2", "contact:gm:+15550100001",
		"contact:gm:+15550100001",
	)
	link := r.appender.envelopes(t)[1].GetIdentity()
	if link.GetSource() != "rcs_fallback" {
		t.Fatalf("source %q", link.GetSource())
	}
}

func TestLinkWithoutContactName(t *testing.T) {
	r := newRig(t, time.Second)
	c := direct(t, "sms-1")
	c.Participants[1].Name = ""
	r.w.Handle(c)
	c.Chat = chat(t, "rcs-2")
	if !r.w.Handle(c) {
		t.Fatal("refused")
	}
	assertIDs(t, r.appender, "link:gm:sms-1>gm:rcs-2")
}

func TestLinkStoreFailureRefuses(t *testing.T) {
	r := newRig(t, time.Second)
	r.store.err = errors.New("db down")
	if r.w.Handle(direct(t, "sms-1")) {
		t.Fatal("accepted despite a store failure")
	}
	if r.appender.calls != 0 {
		t.Fatal("row written despite a store failure")
	}
	r.metrics.assert(t, map[string]int{inbox.ReasonStoreError: 1}, map[string]int{})
}

func TestLinkSwapFailureRefusesAndRepeatsLink(t *testing.T) {
	r := newRig(t, time.Second)
	r.w.Handle(direct(t, "sms-1"))
	r.store.swapErr = errors.New("db down")
	if r.w.Handle(direct(t, "rcs-2")) {
		t.Fatal("accepted despite a failed swap")
	}
	r.store.swapErr = nil
	if !r.w.Handle(direct(t, "rcs-2")) {
		t.Fatal("redelivery refused")
	}
	if !r.w.Handle(direct(t, "rcs-2")) {
		t.Fatal("refused")
	}
	assertIDs(t, r.appender,
		"contact:gm:+15550100001",
		"link:gm:sms-1>gm:rcs-2", "contact:gm:+15550100001",
		"link:gm:sms-1>gm:rcs-2",
		"contact:gm:+15550100001",
	)
	if r.store.last["gm:+15550100001"] != "rcs-2" {
		t.Fatal("redelivery did not record the new conversation")
	}
	r.metrics.assert(t, map[string]int{inbox.ReasonStoreError: 1}, map[string]int{})
}

func TestRefusals(t *testing.T) {
	tests := []struct {
		name   string
		setup  func(*rig)
		reason string
	}{
		{"backlog full", func(r *rig) { r.appender.always = fmt.Errorf("insert: %w", inbox.ErrBacklogFull) }, inbox.ReasonBacklogFull},
		{"transient", func(r *rig) { r.appender.always = fmt.Errorf("insert: %w", inbox.ErrTransient) }, inbox.ReasonStoreError},
		{"append error", func(r *rig) { r.appender.failAt[1] = errors.New("syntax error") }, inbox.ReasonStoreError},
		{"seal error", func(r *rig) { r.sealer.err = errors.New("no key") }, inbox.ReasonStoreError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newRig(t, time.Second)
			tt.setup(r)
			if r.w.Handle(message(t, "1", 0)) {
				t.Fatal("accepted")
			}
			r.metrics.assert(t, map[string]int{tt.reason: 1}, map[string]int{})
			assertIDs(t, r.appender)
		})
	}
}

func TestEndOfTheBaseContextStopsTheWriteInFlight(t *testing.T) {
	r := newRig(t, time.Hour)
	base, cancel := context.WithCancel(context.Background())
	w, err := inbox.New(inbox.Options{Sealer: r.sealer, Appender: r.appender, Links: links.New(r.store), Metrics: r.metrics, Clock: r.clock, Timeout: time.Hour, Context: base})
	if err != nil {
		t.Fatal(err)
	}
	r.appender.block, r.appender.entered = true, make(chan struct{}, 1)
	done := make(chan bool, 1)
	go func() { done <- w.Handle(message(t, "1", 0)) }()
	<-r.appender.entered
	cancel()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("accepted")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the write did not stop with the base context")
	}
	r.metrics.assert(t, map[string]int{inbox.ReasonStoreError: 1}, map[string]int{})
	if w.Handle(message(t, "2", 0)) {
		t.Fatal("accepted after the base context ended")
	}
}

func TestSealFailureWritesNothingOfTheEvent(t *testing.T) {
	r := newRig(t, time.Second)
	r.sealer.err = errors.New("no key")
	if r.w.Handle(message(t, "1", 3)) || r.appender.calls != 0 {
		t.Fatal("partial write before sealing finished")
	}
}

func TestRedeliveryDoesNotDuplicate(t *testing.T) {
	r := newRig(t, time.Second)
	r.appender.failAt[2] = errors.New("x")
	ev := message(t, "7", 3)
	if r.w.Handle(ev) {
		t.Fatal("accepted despite a failed append")
	}
	assertIDs(t, r.appender, "7")
	if !r.w.Handle(ev) {
		t.Fatal("redelivery refused")
	}
	assertIDs(t, r.appender, "7", "7.2", "7.3")
	if r.w.Partial() != 0 {
		t.Fatal("partial state kept after the event completed")
	}
	if !r.w.Handle(ev) {
		t.Fatal("second redelivery refused")
	}
	assertIDs(t, r.appender, "7", "7.2", "7.3", "7", "7.2", "7.3")
	r.metrics.assert(t, map[string]int{inbox.ReasonStoreError: 1}, map[string]int{})
}

func TestRedeliveryAfterRepeatedFailures(t *testing.T) {
	r := newRig(t, time.Second)
	r.appender.failAt[2] = errors.New("x")
	r.appender.failAt[4] = errors.New("x")
	ev := message(t, "7", 4)
	for range 2 {
		if r.w.Handle(ev) {
			t.Fatal("accepted despite failures")
		}
	}
	assertIDs(t, r.appender, "7", "7.2")
	if !r.w.Handle(ev) {
		t.Fatal("refused")
	}
	assertIDs(t, r.appender, "7", "7.2", "7.3", "7.4")
}

func TestLinkRedeliveredAfterPartialFailure(t *testing.T) {
	r := newRig(t, time.Second)
	if !r.w.Handle(direct(t, "sms-1")) {
		t.Fatal("refused")
	}
	r.appender.failAt[3] = errors.New("x")
	if r.w.Handle(direct(t, "rcs-2")) {
		t.Fatal("accepted despite a failed append")
	}
	assertIDs(t, r.appender, "contact:gm:+15550100001", "link:gm:sms-1>gm:rcs-2")
	if !r.w.Handle(direct(t, "rcs-2")) {
		t.Fatal("redelivery refused")
	}
	assertIDs(t, r.appender, "contact:gm:+15550100001", "link:gm:sms-1>gm:rcs-2", "link:gm:sms-1>gm:rcs-2", "contact:gm:+15550100001")
}

func TestLinkNotLostWhenItsAppendFails(t *testing.T) {
	r := newRig(t, time.Second)
	r.w.Handle(direct(t, "sms-1"))
	r.appender.failAt[2] = errors.New("x")
	if r.w.Handle(direct(t, "rcs-2")) {
		t.Fatal("accepted")
	}
	if !r.w.Handle(direct(t, "rcs-2")) {
		t.Fatal("refused")
	}
	assertIDs(t, r.appender, "contact:gm:+15550100001", "link:gm:sms-1>gm:rcs-2", "contact:gm:+15550100001")
}

func TestOversizedPayloadDropped(t *testing.T) {
	r := newRig(t, time.Second)
	big := message(t, "1", 2)
	big.Text = strings.Repeat("x", inbox.MaxPayload)
	if !r.w.Handle(big) {
		t.Fatal("refused")
	}
	assertIDs(t, r.appender, "1.2")
	r.metrics.assert(t, map[string]int{}, map[string]int{inbox.ReasonTooLarge: 1})
}

func TestOversizedSealedPayloadDropped(t *testing.T) {
	r := newRig(t, time.Second)
	r.sealer.overhead = inbox.MaxPayload
	if !r.w.Handle(message(t, "1", 0)) {
		t.Fatal("refused")
	}
	assertIDs(t, r.appender)
	r.metrics.assert(t, map[string]int{}, map[string]int{inbox.ReasonTooLarge: 1})
}

func TestAppendBoundedByTimeout(t *testing.T) {
	r := newRig(t, 50*time.Millisecond)
	r.appender.block = true
	start := time.Now()
	if r.w.Handle(message(t, "1", 0)) {
		t.Fatal("accepted")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("took %v", elapsed)
	}
	r.metrics.assert(t, map[string]int{inbox.ReasonStoreError: 1}, map[string]int{})
}

func TestWaitingForTurnBoundedByTimeout(t *testing.T) {
	r := newRig(t, 300*time.Millisecond)
	r.appender.block = true
	r.appender.entered = make(chan struct{}, 1)
	done := make(chan bool)
	go func() { done <- r.w.Handle(message(t, "1", 0)) }()
	<-r.appender.entered
	start := time.Now()
	if r.w.Handle(message(t, "2", 0)) {
		t.Fatal("accepted while the writer was busy")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("took %v", elapsed)
	}
	if <-done {
		t.Fatal("blocked append accepted")
	}
	r.metrics.assert(t, map[string]int{inbox.ReasonStoreError: 2}, map[string]int{})
}

func TestNilMetrics(t *testing.T) {
	w, err := inbox.New(inbox.Options{Sealer: &fakeSealer{}, Appender: &fakeAppender{}, Links: links.New(&memStore{}), Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if !w.Handle(engine.Message{}) {
		t.Fatal("invalid event refused")
	}
}

func TestPartialStateBounded(t *testing.T) {
	r := newRig(t, time.Second)
	for i := range inbox.MaxPartial + 40 {
		r.appender.mu.Lock()
		r.appender.failAt[r.appender.calls+2] = errors.New("x")
		r.appender.mu.Unlock()
		if r.w.Handle(message(t, fmt.Sprint(i), 2)) {
			t.Fatal("accepted")
		}
	}
	if got := r.w.Partial(); got != inbox.MaxPartial {
		t.Fatalf("partial %d", got)
	}
}

func TestConcurrentHandleKeepsEventsContiguous(t *testing.T) {
	r := newRig(t, 5*time.Second)
	const goroutines, events, attachments = 8, 25, 3
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Go(func() {
			for i := range events {
				if !r.w.Handle(message(t, fmt.Sprintf("g%d-%03d", g, i), attachments)) {
					t.Error("refused")
					return
				}
			}
		})
	}
	wg.Wait()
	got := ids(r.appender.envelopes(t))
	if len(got) != goroutines*events*attachments {
		t.Fatalf("%d rows", len(got))
	}
	last := map[string]string{}
	for i := 0; i < len(got); i += attachments {
		base := got[i]
		for n := 2; n <= attachments; n++ {
			if got[i+n-1] != fmt.Sprintf("%s.%d", base, n) {
				t.Fatalf("event %s interleaved at row %d: %v", base, i+n-1, got[i:i+attachments])
			}
		}
		g := base[:strings.IndexByte(base, '-')]
		if prev, ok := last[g]; ok && prev >= base {
			t.Fatalf("goroutine %s out of order: %s after %s", g, base, prev)
		}
		last[g] = base
	}
}

func TestRefusedRowDoesNotSuppressLaterLink(t *testing.T) {
	r := newRig(t, time.Second)
	if !r.w.Handle(direct(t, "sms-1")) {
		t.Fatal("refused")
	}
	r.appender.failAt[3] = errors.New("x")
	if r.w.Handle(direct(t, "rcs-2")) {
		t.Fatal("accepted despite a failed append")
	}
	for _, conv := range []string{"sms-1", "rcs-2"} {
		if !r.w.Handle(direct(t, conv)) {
			t.Fatalf("%s refused", conv)
		}
	}
	assertIDs(t, r.appender,
		"contact:gm:+15550100001",
		"link:gm:sms-1>gm:rcs-2",
		"contact:gm:+15550100001",
		"link:gm:sms-1>gm:rcs-2", "contact:gm:+15550100001",
	)
	if r.store.last["gm:+15550100001"] != "rcs-2" {
		t.Fatalf("store holds %q", r.store.last["gm:+15550100001"])
	}
}

func TestMemoryIsScopedToTheEvent(t *testing.T) {
	r := newRig(t, time.Second)
	r.appender.failAt[2] = errors.New("x")
	if r.w.Handle(message(t, "7", 3)) {
		t.Fatal("accepted despite a failed append")
	}
	if !r.w.Handle(message(t, "7", 1)) {
		t.Fatal("refused")
	}
	assertIDs(t, r.appender, "7", "7")
}

func TestTransientAppendIsRetried(t *testing.T) {
	r := newRig(t, time.Second)
	r.appender.failAt[1] = fmt.Errorf("insert: %w", inbox.ErrTransient)
	r.appender.failAt[2] = fmt.Errorf("insert: %w", inbox.ErrBacklogFull)
	if !r.w.Handle(message(t, "1", 0)) {
		t.Fatal("refused")
	}
	assertIDs(t, r.appender, "1")
	if got := fmt.Sprint(r.clock.slept()); got != "[250ms 500ms]" {
		t.Fatalf("slept %s", got)
	}
	r.metrics.assert(t, map[string]int{}, map[string]int{})
}

func TestRetryGivesUpAfterThirtySeconds(t *testing.T) {
	r := newRig(t, time.Minute)
	r.appender.always = inbox.ErrBacklogFull
	if r.w.Handle(message(t, "1", 0)) {
		t.Fatal("accepted")
	}
	want := "[250ms 500ms 1s 2s 4s 5s 5s 5s 5s 2.25s]"
	if got := fmt.Sprint(r.clock.slept()); got != want {
		t.Fatalf("slept %s, want %s", got, want)
	}
	if r.appender.calls != 11 {
		t.Fatalf("%d attempts", r.appender.calls)
	}
	r.metrics.assert(t, map[string]int{inbox.ReasonBacklogFull: 1}, map[string]int{})
}

func TestPermanentAppendErrorIsNotRetried(t *testing.T) {
	r := newRig(t, time.Second)
	r.appender.always = errors.New("permission denied")
	if r.w.Handle(message(t, "1", 0)) {
		t.Fatal("accepted")
	}
	if r.appender.calls != 1 || len(r.clock.slept()) != 0 {
		t.Fatalf("%d attempts, slept %v", r.appender.calls, r.clock.slept())
	}
}

type stuckClock struct{ fakeClock }

func (c *stuckClock) After(time.Duration) <-chan time.Time { return nil }

func TestRetryBoundByTimeout(t *testing.T) {
	a := &fakeAppender{failAt: map[int]error{}, always: inbox.ErrTransient}
	m := newMetrics()
	w, err := inbox.New(inbox.Options{Sealer: &fakeSealer{}, Appender: a, Links: links.New(&memStore{}), Metrics: m, Clock: &stuckClock{}, Timeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if w.Handle(message(t, "1", 0)) {
		t.Fatal("accepted")
	}
	m.assert(t, map[string]int{inbox.ReasonStoreError: 1}, map[string]int{})
}

func edit(t testing.TB, id, fp string) engine.Edit {
	return engine.Edit{Chat: chat(t, "42"), ID: id, Sender: party(t, "+15550100001"), Text: "text " + fp, Fingerprint: fp}
}

func TestRepeatedEditContentGetsNewID(t *testing.T) {
	r := newRig(t, time.Second)
	for _, fp := range []string{"fa", "fb", "fa", "fb"} {
		if !r.w.Handle(edit(t, "1", fp)) {
			t.Fatal("refused")
		}
	}
	got := ids(r.appender.envelopes(t))
	seen := map[string]bool{}
	for i, id := range got {
		if seen[id] {
			t.Fatalf("edit %d reuses id %q: %v", i, id, got)
		}
		seen[id] = true
	}
	if len(got) != 4 || !strings.HasPrefix(got[2], "1~fa~") || !strings.HasPrefix(got[3], "1~fb~") {
		t.Fatalf("rows %v", got)
	}
	if edits, _ := r.w.Memory(); edits != 0 {
		t.Fatalf("%d edit revisions kept after success", edits)
	}
}

func TestRefusedEditKeepsIDOnRedelivery(t *testing.T) {
	r := newRig(t, time.Second)
	ev := edit(t, "1", "fa")
	ev.Attachments = []engine.Attachment{{Kind: engine.MediaImage}, {Kind: engine.MediaImage}}
	r.appender.failAt[2] = errors.New("x")
	if r.w.Handle(ev) {
		t.Fatal("accepted despite a failed append")
	}
	r.clock.After(time.Second)
	if !r.w.Handle(ev) {
		t.Fatal("redelivery refused")
	}
	got := ids(r.appender.envelopes(t))
	if len(got) != 2 || got[1] != got[0]+".2" {
		t.Fatalf("redelivery changed the edit id: %v", got)
	}
}

func TestEditRevisionsBounded(t *testing.T) {
	r := newRig(t, time.Second)
	for i := range inbox.MaxEdits + 20 {
		r.appender.mu.Lock()
		r.appender.failAt[r.appender.calls+1] = errors.New("x")
		r.appender.mu.Unlock()
		r.w.Handle(edit(t, fmt.Sprint(i), "fa"))
	}
	if edits, _ := r.w.Memory(); edits != inbox.MaxEdits {
		t.Fatalf("%d edit revisions", edits)
	}
}

func TestEchoIDIsUsedForLaterReferences(t *testing.T) {
	r := newRig(t, time.Second)
	echo := message(t, "5521", 0)
	echo.SendID = "tmp_123456789012"
	echo.FromMe = true
	reply := message(t, "5522", 0)
	reply.ReplyTo = "5521"
	other := message(t, "5523", 0)
	other.Chat = chat(t, "43")
	other.ReplyTo = "5521"
	change := edit(t, "5521", "fa")
	change.Attachments = []engine.Attachment{{Kind: engine.MediaImage}, {Kind: engine.MediaImage}}
	for _, ev := range []engine.Event{echo, reply, other, change, engine.Revoke{Chat: chat(t, "42"), ID: "5521", Sender: party(t, "+15550100001")}} {
		if !r.w.Handle(ev) {
			t.Fatalf("%T refused", ev)
		}
	}
	envs := r.appender.envelopes(t)
	if len(envs) != 6 {
		t.Fatalf("%d rows", len(envs))
	}
	if id := envs[0].GetMessage().GetId(); id != "tmp_123456789012" {
		t.Fatalf("echo stored as %q", id)
	}
	if id := envs[1].GetMessage().GetReply().GetId(); id != "tmp_123456789012" {
		t.Fatalf("reply points at %q", id)
	}
	if id := envs[2].GetMessage().GetReply().GetId(); id != "5521" {
		t.Fatalf("reply in another chat points at %q", id)
	}
	for i, want := range []string{"tmp_123456789012", "tmp_123456789012.2", "tmp_123456789012"} {
		if id := envs[3+i].GetMessage().GetTarget().GetId(); id != want {
			t.Fatalf("row %d targets %q, want %q", 3+i, id, want)
		}
	}
	if _, aliases := r.w.Memory(); aliases != 1 {
		t.Fatalf("%d aliases", aliases)
	}
}

func TestAliasesBounded(t *testing.T) {
	r := newRig(t, time.Second)
	for i := range inbox.MaxAliases + 20 {
		m := message(t, fmt.Sprint(i), 0)
		m.SendID = fmt.Sprintf("tmp_%012d", i)
		if !r.w.Handle(m) {
			t.Fatal("refused")
		}
	}
	if _, aliases := r.w.Memory(); aliases != inbox.MaxAliases {
		t.Fatalf("%d aliases", aliases)
	}
}
