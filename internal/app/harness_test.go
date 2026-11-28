package app

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/comms-broker/gm-runner/internal/config"
	"github.com/comms-broker/gm-runner/internal/engine"
	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/keys"
	"github.com/comms-broker/gm-runner/internal/seal"
	"github.com/comms-broker/gm-runner/internal/testdb"
	"github.com/comms-broker/gm-runner/pkg/awstest"
)

const (
	testToken  = "test-token-0123456789abcdef0123456789abcdef"
	testKMSKey = "alias/gm-runner-test"
	testBus    = "cb-test-bus"
	testRegion = "eu-west-1"
)

func TestMain(m *testing.M) { testdb.Main(m) }

type env struct {
	t      *testing.T
	acct   *testdb.Account
	db     *pgxpool.Pool
	aws    *awstest.Server
	master []byte
	vars   map[string]string
}

func newEnv(t *testing.T) *env {
	t.Helper()
	acct := testdb.NewAccount(t)
	srv := awstest.New()
	t.Cleanup(srv.Close)
	master := make([]byte, 32)
	_, _ = rand.Read(master)
	wrapped, err := srv.Encrypt(testKMSKey, master, map[string]string{keys.ContextTenant: acct.TenantID, keys.ContextAccount: acct.AccountID})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(context.Background(), acct.SuperuserDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	e := &env{t: t, acct: acct, db: pool, aws: srv, master: master}
	e.exec("UPDATE accounts SET wrapped_key = $1 WHERE id = $2", wrapped, acct.AccountID)
	e.vars = map[string]string{
		"CB_TENANT_ID":       acct.TenantID,
		"CB_ACCOUNT_ID":      acct.AccountID,
		"CB_CHANNEL":         "gm",
		"CB_ENGINE":          "fake",
		"CB_EXPECTED_NUMBER": testdb.DefaultNumber,
		"CB_GRPC_ADDR":       "127.0.0.1:0",
		"CB_HEALTH_ADDR":     "127.0.0.1:0",
		"CB_RUNNER_TOKEN":    testToken,
		"CB_DATABASE_URL":    acct.DSN,
		"CB_EVENT_BUS":       testBus,
		"CB_KMS_KEY_ID":      testKMSKey,
		"AWS_REGION":         testRegion,
		"AWS_ENDPOINT_URL":   srv.URL(),
		"CB_DRAIN_TIMEOUT":   "30s",
		"CB_LOG_LEVEL":       "debug",
		"CB_SOMETHING_ELSE":  "ignored by the runner",
	}
	return e
}

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := e.db.Exec(ctx, sql, args...); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
}

func (e *env) count(sql string, args ...any) int {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var n int
	if err := e.db.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
	return n
}

func (e *env) script(v any) {
	e.t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		e.t.Fatal(err)
	}
	e.vars["CB_FAKE_SCRIPT"] = string(b)
}

func (e *env) config() (config.Config, error) {
	return config.FromEnv(func(name string) (string, bool) {
		v, ok := e.vars[name]
		return v, ok
	})
}

func (e *env) sealer(label string) *seal.Sealer {
	e.t.Helper()
	m, err := keys.FromBytes(e.master)
	if err != nil {
		e.t.Fatal(err)
	}
	s, err := m.Sealer(label, e.acct.TenantID, e.acct.AccountID)
	if err != nil {
		e.t.Fatal(err)
	}
	return s
}

func (e *env) inbox() []*runnerv1.InboxEnvelope {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rows, err := e.db.Query(ctx, "SELECT payload FROM inbox WHERE account_id = $1 ORDER BY seq", e.acct.AccountID)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	s := e.sealer(keys.LabelInboxSeal)
	var out []*runnerv1.InboxEnvelope
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			e.t.Fatal(err)
		}
		plain, err := s.Open(payload)
		if err != nil {
			e.t.Fatalf("open an inbox row: %v", err)
		}
		var env runnerv1.InboxEnvelope
		if err := proto.Unmarshal(plain, &env); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, &env)
	}
	if err := rows.Err(); err != nil {
		e.t.Fatal(err)
	}
	return out
}

func (e *env) deviceRows() int {
	return e.count("SELECT count(*) FROM device_store WHERE account_id = $1", e.acct.AccountID)
}

func (e *env) busEntries(detailType string) []awstest.Entry {
	var out []awstest.Entry
	for _, en := range e.aws.Entries() {
		if detailType == "" || en.DetailType == detailType {
			out = append(out, en)
		}
	}
	return out
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type instance struct {
	t        *testing.T
	env      *env
	out      *syncBuffer
	cancel   context.CancelFunc
	done     chan error
	grpcAddr string
	httpAddr string
	conn     *grpc.ClientConn
	client   runnerv1.RunnerServiceClient
	finished bool
}

func (e *env) testDeps(addrs chan<- net.Addr) deps {
	d := defaultDeps()
	d.credentials = credentials.NewStaticCredentialsProvider("AKIDTEST", "secret-test", "")
	d.getenv = func(string) string { return "" }
	d.listen = func(network, address string) (net.Listener, error) {
		l, err := net.Listen(network, address)
		if err == nil {
			addrs <- l.Addr()
		}
		return l, err
	}
	return d
}

func (e *env) start() *instance {
	e.t.Helper()
	in := e.startWith(func(*deps) {})
	in.ready()
	return in
}

func (in *instance) ready() {
	in.t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for in.logLines("engine_started") == 0 {
		select {
		case err := <-in.done:
			in.done <- err
			in.t.Fatalf("run ended before the engine started: %v\n%s", err, in.logs())
		default:
		}
		if time.Now().After(deadline) {
			in.t.Fatalf("the engine did not start\n%s", in.logs())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (e *env) startWith(edit func(*deps)) *instance {
	e.t.Helper()
	cfg, err := e.config()
	if err != nil {
		e.t.Fatalf("config: %v", err)
	}
	addrs := make(chan net.Addr, 2)
	d := e.testDeps(addrs)
	edit(&d)
	ctx, cancel := context.WithCancel(context.Background())
	in := &instance{t: e.t, env: e, out: &syncBuffer{}, cancel: cancel, done: make(chan error, 1)}
	go func() { in.done <- run(ctx, cfg, in.out, d) }()
	for i := range 2 {
		select {
		case a := <-addrs:
			if i == 0 {
				in.grpcAddr = a.String()
			} else {
				in.httpAddr = a.String()
			}
		case err := <-in.done:
			cancel()
			e.t.Fatalf("run ended before listening: %v\n%s", err, in.out.String())
		case <-time.After(60 * time.Second):
			cancel()
			e.t.Fatalf("run did not listen\n%s", in.out.String())
		}
	}
	conn, err := grpc.NewClient("passthrough:///"+in.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		e.t.Fatal(err)
	}
	in.conn, in.client = conn, runnerv1.NewRunnerServiceClient(conn)
	e.t.Cleanup(func() {
		if !in.finished {
			in.stop()
		}
	})
	return in
}

func (in *instance) ctx() context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	in.t.Cleanup(cancel)
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+testToken)
}

func (in *instance) stop() error {
	in.t.Helper()
	in.cancel()
	return in.wait()
}

func (in *instance) wait() error {
	in.t.Helper()
	select {
	case err := <-in.done:
		in.finished = true
		_ = in.conn.Close()
		return err
	case <-time.After(90 * time.Second):
		in.t.Fatalf("run did not return\n%s", in.out.String())
		return nil
	}
}

func (in *instance) state() *runnerv1.EngineStatus {
	in.t.Helper()
	resp, err := in.client.GetState(in.ctx(), &runnerv1.GetStateRequest{})
	if err != nil {
		in.t.Fatalf("GetState: %v", err)
	}
	return resp.GetStatus()
}

func (in *instance) waitState(state runnerv1.EngineState, reason runnerv1.DisconnectReason) *runnerv1.EngineStatus {
	in.t.Helper()
	var last *runnerv1.EngineStatus
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		last = in.state()
		if last.GetState() == state && last.GetReason() == reason {
			return last
		}
		time.Sleep(20 * time.Millisecond)
	}
	in.t.Fatalf("state %v, want %v/%v\n%s", last, state, reason, in.out.String())
	return nil
}

func (in *instance) pairQR() []*runnerv1.PairResponse {
	in.t.Helper()
	stream, err := in.client.Pair(in.ctx(), &runnerv1.PairRequest{Method: runnerv1.PairMethod_PAIR_METHOD_QR, ExpectedNumber: testdb.DefaultNumber})
	if err != nil {
		in.t.Fatal(err)
	}
	return recvAll(in.t, stream)
}

func recvAll(t *testing.T, stream grpc.ServerStreamingClient[runnerv1.PairResponse]) []*runnerv1.PairResponse {
	t.Helper()
	var out []*runnerv1.PairResponse
	for {
		r, err := stream.Recv()
		if err != nil {
			if len(out) == 0 {
				t.Fatalf("Pair: %v", err)
			}
			return out
		}
		out = append(out, r)
		if r.GetSucceeded() != nil || r.GetRejected() != nil {
			return out
		}
	}
}

func (in *instance) get(path string) *http.Response {
	in.t.Helper()
	client := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(in.ctx(), http.MethodGet, "http://"+in.httpAddr+path, nil)
	if err != nil {
		in.t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		in.t.Fatal(err)
	}
	in.t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func (in *instance) logs() string { return in.out.String() }

func (in *instance) logLines(event string) int {
	n := 0
	for _, line := range strings.Split(in.logs(), "\n") {
		if strings.Contains(line, `"event":"`+event+`"`) {
			n++
		}
	}
	return n
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

type key struct {
	kind string
	id   string
}

func describe(env *runnerv1.InboxEnvelope) key {
	switch ev := env.GetEvent().(type) {
	case *runnerv1.InboxEnvelope_Message:
		m := ev.Message
		switch m.GetKind() {
		case runnerv1.MessageKind_MESSAGE_KIND_EDIT:
			return key{"edit", m.GetTarget().GetId()}
		case runnerv1.MessageKind_MESSAGE_KIND_REVOKE:
			return key{"revoke", m.GetTarget().GetId()}
		}
		return key{"message", m.GetId()}
	case *runnerv1.InboxEnvelope_Group:
		return key{"group", ev.Group.GetChat()}
	case *runnerv1.InboxEnvelope_Contact:
		return key{"contact", ev.Contact.GetUser()}
	case *runnerv1.InboxEnvelope_Identity:
		return key{"link", ev.Identity.GetFromId() + ">" + ev.Identity.GetToId()}
	}
	return key{"other", ""}
}

func keysOf(envs []*runnerv1.InboxEnvelope) []key {
	out := make([]key, 0, len(envs))
	for _, e := range envs {
		out = append(out, describe(e))
	}
	return out
}

func chat(id string) string {
	c, err := engine.NewChatID(id)
	if err != nil {
		panic(err)
	}
	return c.String()
}
