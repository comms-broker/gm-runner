// SPDX-License-Identifier: Apache-2.0

package suite

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const (
	backlogCap     = 5000
	ingestWindow   = 30 * time.Second
	refusedBacklog = `commsbroker_runner_ingest_refused_total{reason="backlog_full"}`
)

func testIngestOrder(t *testing.T, w *world) {
	a, _, sc := w.paired(t, Plan{Steps: []Step{{Messages: 60}}}, startOptions{})
	other := w.account(t, accountOptions{})
	a.waitRows(t, waitDefault, len(sc.Inbox))
	rows := a.rows(t, 0)
	got := a.openRows(t, rows)
	w.checkEnvelopes(t, got, sc.Inbox)
	chats := map[string]bool{}
	for _, row := range got {
		m := row.env.GetMessage()
		chats[m.GetChat()] = true
		if !strings.HasPrefix(m.GetChat(), w.p.Prefix) || !strings.HasPrefix(m.GetSender(), w.p.Prefix) {
			t.Errorf("row %d: chat %q and sender %q must carry the prefix %q", row.Seq, m.GetChat(), m.GetSender(), w.p.Prefix)
		}
		if _, err := Open(other.Master, LabelInboxSeal, other.Tenant, other.ID, row.Payload); err == nil {
			t.Errorf("row %d opens with another account's key", row.Seq)
		}
		if _, err := Open(a.Master, LabelInboxSeal, other.Tenant, other.ID, row.Payload); err == nil {
			t.Errorf("row %d opens with another account's additional data", row.Seq)
		}
		if _, err := Open(a.Master, LabelDeviceStore, a.Tenant, a.ID, row.Payload); err == nil {
			t.Errorf("row %d opens with the device-store subkey", row.Seq)
		}
	}
	if len(chats) < 3 {
		t.Errorf("the script spans %d chats, want several", len(chats))
	}
}

func testEditRevoke(t *testing.T, w *world) {
	a, _, sc := w.paired(t, Plan{Steps: []Step{{Changes: true}}}, startOptions{})
	a.waitRows(t, waitDefault, len(sc.Inbox))
	got := a.envelopes(t)
	w.checkEnvelopes(t, got, sc.Inbox)
	kinds := map[runnerv1.MessageKind]bool{}
	for _, row := range got {
		m := row.env.GetMessage()
		kinds[m.GetKind()] = true
		if (m.GetKind() == runnerv1.MessageKind_MESSAGE_KIND_EDIT || m.GetKind() == runnerv1.MessageKind_MESSAGE_KIND_REVOKE) && m.GetTarget().GetId() == "" {
			t.Errorf("%v row %d has no target", m.GetKind(), row.Seq)
		}
	}
	if !kinds[runnerv1.MessageKind_MESSAGE_KIND_EDIT] || !kinds[runnerv1.MessageKind_MESSAGE_KIND_REVOKE] {
		t.Errorf("the rows carry kinds %v, want an edit and a revocation", kinds)
	}
}

func testRekey(t *testing.T, w *world) {
	a, _, sc := w.paired(t, Plan{Steps: []Step{{IdentityLink: true}}}, startOptions{})
	a.waitRows(t, waitDefault, len(sc.Inbox))
	got := a.envelopes(t)
	w.checkEnvelopes(t, got, sc.Inbox)
	links := 0
	for _, row := range got {
		if row.env.GetIdentity() != nil {
			links++
		}
	}
	if links == 0 {
		t.Errorf("the identity-link scenario wrote no IdentityLink row")
	}
}

var fillerPayload = []byte(strings.Repeat("\x00", 40))

func (a *Account) fillBacklog(t testing.TB) {
	t.Helper()
	n := backlogCap - a.count(t, `SELECT count(*) FROM inbox WHERE account_id = $1 AND NOT quarantined`, a.ID)
	a.super(t, `INSERT INTO inbox (tenant_id, account_id, payload) SELECT $1, $2, $3 FROM generate_series(1, $4)`, a.Tenant, a.ID, fillerPayload, n)
}

func (a *Account) freeBacklog(t testing.TB, n int) {
	t.Helper()
	a.super(t, `DELETE FROM inbox WHERE seq IN (SELECT seq FROM inbox WHERE account_id = $1 AND payload = $2 ORDER BY seq DESC LIMIT $3)`, a.ID, fillerPayload, n)
}

func (a *Account) clearBacklog(t testing.TB) {
	t.Helper()
	a.super(t, `DELETE FROM inbox WHERE account_id = $1 AND payload = $2`, a.ID, fillerPayload)
}

func (a *Account) runnerRows(t testing.TB) []openedRow {
	t.Helper()
	var keep []inboxRow
	for _, row := range a.rows(t, 0) {
		if string(row.Payload) != string(fillerPayload) {
			keep = append(keep, row)
		}
	}
	return a.openRows(t, keep)
}

func testBacklogCap(t *testing.T, w *world) {
	a := w.account(t, accountOptions{})
	sc := w.p.Script(Plan{Steps: []Step{{Messages: 3}, {Wait: 3 * time.Second}, {Messages: 3}}})
	a.fillBacklog(t)
	r := a.start(t, sc, startOptions{})
	r.pair()
	r.waitConnected(connectTimeout)
	holds(t, 5*time.Second, "no inbox write while the backlog is full", func() (bool, string) {
		n := len(a.runnerRows(t))
		return n == 0, fmt.Sprintf("%d rows written", n)
	})
	if v := r.metrics()[refusedBacklog]; v != 0 {
		t.Errorf("%s = %v inside the retry window, want 0", refusedBacklog, v)
	}
	a.freeBacklog(t, sc.Marks[0])
	eventually(t, waitDefault, "the first events in the room freed in the backlog", func() (bool, string) {
		n := len(a.runnerRows(t))
		return n >= sc.Marks[0], fmt.Sprintf("%d rows", n)
	})
	filled := time.Now()
	if n := a.count(t, `SELECT count(*) FROM inbox WHERE account_id = $1 AND NOT quarantined`, a.ID); n != backlogCap {
		t.Fatalf("the backlog holds %d rows once the first events are in, want the cap of %d", n, backlogCap)
	}
	w.checkEnvelopes(t, a.runnerRows(t), sc.Inbox[:sc.Marks[0]])

	b, _, scb := w.paired(t, Plan{Steps: []Step{{Messages: 5}}}, startOptions{})
	b.waitRows(t, waitDefault, len(scb.Inbox))

	eventually(t, ingestWindow+20*time.Second, "the refusal of an event after the retry window", func() (bool, string) {
		n := len(a.runnerRows(t))
		if n != sc.Marks[0] {
			t.Fatalf("%d rows while the backlog is full, want %d", n, sc.Marks[0])
		}
		v := r.metrics()[refusedBacklog]
		if v > 0 && time.Since(filled) < ingestWindow-time.Second {
			t.Fatalf("%s rose %s after the backlog filled, inside the %s retry window", refusedBacklog, time.Since(filled), ingestWindow)
		}
		return v > 0, fmt.Sprintf("%s = %v", refusedBacklog, v)
	})
	if w.p.Capabilities.ReconnectsAfterRefusal {
		r.waitConnected(connectTimeout)
	} else if st, err := r.state(); err != nil || st.GetState() != runnerv1.EngineState_ENGINE_STATE_CONNECTED {
		t.Errorf("after a refusal the state is %s, %v; want connected", describeStatus(st), err)
	}
	a.clearBacklog(t)
	eventually(t, waitDefault, "later events after the backlog drained again", func() (bool, string) {
		got := a.runnerRows(t)
		if len(got) < len(sc.Inbox)-1 {
			return false, fmt.Sprintf("%d rows", len(got))
		}
		tail := got[len(got)-2:]
		want := sc.Inbox[len(sc.Inbox)-2:]
		return w.sameEnvelope(tail[0].env, want[0]) && w.sameEnvelope(tail[1].env, want[1]), fmt.Sprintf("%d rows", len(got))
	})
}

func testIsolation(t *testing.T, w *world) {
	plan := Plan{Steps: []Step{{Messages: 5}}}
	var (
		wg    sync.WaitGroup
		accts [2]*Account
		runs  [2]*Runner
		scs   [2]Scenario
	)
	for i := range accts {
		accts[i] = w.account(t, accountOptions{})
		scs[i] = w.p.Script(plan)
		runs[i] = accts[i].start(t, scs[i], startOptions{})
	}
	for i := range accts {
		wg.Go(func() { runs[i].pair() })
	}
	wg.Wait()
	for i, a := range accts {
		a.waitRows(t, waitDefault, len(scs[i].Inbox))
		w.checkEnvelopes(t, a.envelopes(t), scs[i].Inbox)
		checkDeviceStore(t, a)
	}
	a, b := accts[0], accts[1]
	runs[0].stop()
	bRows, bStore := b.inboxCount(t), b.deviceRows(t)
	for _, env := range []map[string]string{
		{"CB_TENANT_ID": b.Tenant, "CB_ACCOUNT_ID": b.ID, "CB_RUNNER_TOKEN": b.Token},
		{"CB_TENANT_ID": b.Tenant},
	} {
		intruder := a.start(t, w.p.Script(plan), startOptions{noHealth: true, env: env})
		if code := intruder.mustExit(startTimeout); code == 0 {
			t.Errorf("a runner with account %s's login and %v exited 0", a.ID, env)
		}
		if n, s := b.inboxCount(t), b.deviceRows(t); n != bRows || s != bStore {
			t.Errorf("account %s now has %d inbox and %d device_store rows, was %d and %d", b.ID, n, s, bRows, bStore)
		}
		if n := a.count(t, `SELECT count(*) FROM inbox WHERE account_id = $1 AND tenant_id <> $2`, a.ID, a.Tenant); n != 0 {
			t.Errorf("%d inbox rows of account %s carry another tenant", n, a.ID)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), sqlTimeout)
	defer cancel()
	conn, err := pgx.Connect(ctx, a.DSN())
	if err != nil {
		t.Fatalf("connect as %s: %v", a.Role, err)
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, `INSERT INTO inbox (tenant_id, account_id, payload) VALUES ($1, $2, $3)`, b.Tenant, b.ID, fillerPayload); err == nil {
		t.Errorf("login %s inserted an inbox row for account %s", a.Role, b.ID)
	}
	var seen int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM device_store WHERE account_id = $1`, b.ID).Scan(&seen); err != nil || seen != 0 {
		t.Errorf("login %s sees %d device_store rows of account %s (%v)", a.Role, seen, b.ID, err)
	}
}

func testConnectionBudget(t *testing.T, w *world) {
	a := w.account(t, accountOptions{})
	// The login is created with CONNECTION LIMIT 4, which would hide any use above 4.
	a.super(t, `ALTER ROLE `+pgx.Identifier{a.Role}.Sanitize()+` CONNECTION LIMIT -1`)
	var peak atomic.Int64
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
			ctx, cancel := context.WithTimeout(context.Background(), sqlTimeout)
			var n int64
			if err := a.w.super.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE usename = $1`, a.Role).Scan(&n); err == nil && n > peak.Load() {
				peak.Store(n)
			}
			cancel()
		}
	}()
	sc := w.p.Script(Plan{Interval: 5 * time.Millisecond, Steps: []Step{{Messages: 150}}})
	r := a.start(t, sc, startOptions{})
	r.pair()
	r.waitConnected(connectTimeout)
	for range 3 {
		resp, err := r.send(&runnerv1.SendRequest{SendId: newSendID(t), Chat: w.p.SendChat, Text: "connection budget probe"})
		if err != nil || resp.GetOutcome() != runnerv1.SendOutcome_SEND_OUTCOME_SENT {
			t.Errorf("Send during ingest: %v, %v", resp, err)
		}
	}
	eventually(t, waitDefault, "the script and the sent messages in the inbox", func() (bool, string) {
		n := a.inboxCount(t)
		return n >= len(sc.Inbox)+3, fmt.Sprintf("%d rows", n)
	})
	close(stop)
	<-done
	t.Logf("peak connections of %s: %d", a.Role, peak.Load())
	if peak.Load() > 4 || peak.Load() == 0 {
		t.Errorf("the runner's login held at most %d connections; want 1 to 4", peak.Load())
	}
}
