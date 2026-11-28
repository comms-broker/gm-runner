// Package app wires the runner's layers into one process for one account and runs it until its context ends.
package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"runtime/debug"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"

	"github.com/comms-broker/gm-runner/internal/budget"
	"github.com/comms-broker/gm-runner/internal/buildinfo"
	"github.com/comms-broker/gm-runner/internal/config"
	"github.com/comms-broker/gm-runner/internal/engine"
	"github.com/comms-broker/gm-runner/internal/events"
	"github.com/comms-broker/gm-runner/internal/fake"
	"github.com/comms-broker/gm-runner/internal/gm"
	"github.com/comms-broker/gm-runner/internal/httpd"
	"github.com/comms-broker/gm-runner/internal/inbox"
	"github.com/comms-broker/gm-runner/internal/keys"
	"github.com/comms-broker/gm-runner/internal/links"
	"github.com/comms-broker/gm-runner/internal/logx"
	"github.com/comms-broker/gm-runner/internal/metrics"
	"github.com/comms-broker/gm-runner/internal/rpc"
	"github.com/comms-broker/gm-runner/internal/safego"
	"github.com/comms-broker/gm-runner/internal/seal"
	"github.com/comms-broker/gm-runner/internal/store"
	"github.com/comms-broker/gm-runner/internal/transport"
	"github.com/comms-broker/gm-runner/internal/transport/awsconf"
	"github.com/comms-broker/gm-runner/internal/transport/bus"
	"github.com/comms-broker/gm-runner/internal/transport/kms"
	"github.com/comms-broker/gm-runner/internal/transport/publisher"
)

const (
	MemoryLimit     = 100 << 20
	BacklogEvery    = 30 * time.Second
	InboxTimeout    = 45 * time.Second
	EngineNameReal  = "libgm"
	EngineNameFake  = "fake"
	closeTimeout    = 5 * time.Second
	failFlushWindow = 5 * time.Second
)

var (
	ErrAccountMissing = errors.New("app: the account row is missing or not visible to this login")
	ErrWrongChannel   = errors.New("app: the account's channel is not gm")
	ErrNumberMismatch = errors.New("app: the account's expected_number differs from CB_EXPECTED_NUMBER")
	ErrSandboxReal    = errors.New("app: a sandbox account cannot run with CB_ENGINE=real")
	ErrAccountDeleted = errors.New("app: the account has no wrapped key because it is being deleted")
)

type deps struct {
	clock       engine.Clock
	now         func() time.Time
	getenv      func(string) string
	listen      func(network, address string) (net.Listener, error)
	credentials aws.CredentialsProvider
	instanceID  func() (string, error)
}

func defaultDeps() deps {
	return deps{
		clock:      engine.SystemClock(),
		now:        time.Now,
		getenv:     os.Getenv,
		listen:     net.Listen,
		instanceID: newInstanceID,
	}
}

func Run(ctx context.Context, cfg config.Config, stdout io.Writer) error {
	return run(ctx, cfg, stdout, defaultDeps())
}

type cleanup struct {
	fns []func()
}

func (c *cleanup) push(fn func()) { c.fns = append(c.fns, fn) }

func (c *cleanup) run() {
	for i := len(c.fns) - 1; i >= 0; i-- {
		c.fns[i]()
	}
	c.fns = nil
}

func ignoreCanceled(err error) error {
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

func once(fn func()) func() {
	var o sync.Once
	return func() { o.Do(fn) }
}

type runner struct {
	cfg  config.Config
	deps deps
	log  *slog.Logger
	reg  *metrics.Registry
	info buildinfo.Info

	store    *store.Store
	aws      *awsconf.Clients
	kv       *store.KV
	inboxKey *seal.Sealer
	fence    *fence

	transport *publisher.Publisher
	events    *events.Publisher
	pairing   *rpc.Pairing
	ref       *engineRef
	budget    *budgetRef
	grpc      *rpc.Server
	http      *httpd.Server
	serveErr  chan error

	stopServers func(ctx context.Context)
	stopTracing func(ctx context.Context)
	stopBacklog func()
	flushEvents func(ctx context.Context)
}

func run(ctx context.Context, cfg config.Config, stdout io.Writer, d deps) (err error) {
	r := &runner{cfg: cfg, deps: d, log: logx.New(stdout, cfg.LogLevel()), reg: metrics.NewRegistry(), info: buildinfo.Read(), fence: newFence(d.now, fenceWait)}
	safego.Install(r.log, r.reg)
	if d.getenv("GOMEMLIMIT") == "" {
		debug.SetMemoryLimit(MemoryLimit)
	}
	r.log.Info("starting", slog.String("event", "start"), slog.String("version", r.info.Version), slog.String("revision", r.info.Revision), slog.Any("config", cfg))
	var c cleanup
	defer c.run()
	defer func() {
		if err != nil && ctx.Err() != nil && errors.Is(err, context.Canceled) {
			r.log.Info("stopped during start", slog.String("event", "stopped"))
			err = nil
		}
		if err != nil {
			r.log.Error("runner failed", slog.String("event", "failed"), slog.String("error", err.Error()))
		}
	}()
	r.aws = r.newAWSClients(&c)
	if err := r.startTransports(ctx, &c); err != nil {
		return err
	}
	if err := r.startListeners(&c); err != nil {
		return err
	}
	if err := r.openUntilReady(ctx, &c); err != nil {
		if ctx.Err() != nil {
			return r.drainIdle()
		}
		return err
	}

	instance, err := d.instanceID()
	if err != nil {
		return fmt.Errorf("app: instance id: %w", err)
	}
	l := &lease{store: r.store, instance: instance, clock: d.clock, log: r.log}
	acquired := make(chan error, 1)
	acquireCtx, stopAcquire := context.WithCancel(ctx)
	defer stopAcquire()
	go func() { acquired <- l.acquire(acquireCtx) }()
	select {
	case err := <-acquired:
		if err != nil {
			if ctx.Err() != nil {
				return r.drainIdle()
			}
			return err
		}
	case err := <-r.serveErr:
		stopAcquire()
		return errors.Join(err, ignoreCanceled(<-acquired))
	}
	r.startBacklog(&c)
	return r.serve(ctx, &c, l)
}

func (r *runner) openUntilReady(ctx context.Context, c *cleanup) error {
	for attempt := 1; ; attempt++ {
		err := r.openStore(ctx)
		if err == nil {
			c.push(r.store.Close)
			return nil
		}
		if r.store != nil {
			r.store.Close()
			r.store = nil
		}
		if ctx.Err() != nil || !retryableStart(err) {
			return err
		}
		if attempt == 1 {
			r.log.Warn("the database or KMS is not available yet, retrying", slog.String("event", "start_retry"), slog.String("error", err.Error()))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-r.deps.clock.After(LeaseEvery):
		case err := <-r.serveErr:
			return err
		}
	}
}

func retryableStart(err error) bool {
	if store.Transient(err) || transport.IsRetryable(err) {
		return true
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch pgErr.Code {
		case "53300", "57P03":
			return true
		}
		return false
	}
	_, isNet := errors.AsType[net.Error](err)
	return isNet
}

func (r *runner) openStore(ctx context.Context) error {
	cfg := r.cfg
	st, err := store.Open(ctx, store.Config{DSN: cfg.DatabaseURL().Reveal(), TenantID: cfg.TenantID(), AccountID: cfg.AccountID()})
	if err != nil {
		return fmt.Errorf("app: open the database: %w", err)
	}
	r.store = st
	acct, err := st.Account(ctx)
	switch {
	case errors.Is(err, store.ErrAccountDeleted):
		return ErrAccountDeleted
	case errors.Is(err, store.ErrAccountNotFound):
		return ErrAccountMissing
	case err != nil:
		return fmt.Errorf("app: read the account: %w", err)
	case acct.Channel != config.ChannelGM:
		return ErrWrongChannel
	case acct.ExpectedNumber != cfg.ExpectedNumber():
		return ErrNumberMismatch
	case acct.Sandbox && cfg.Engine() == config.EngineReal:
		return ErrSandboxReal
	}
	master, err := keys.Unwrap(ctx, kms.New(r.aws), acct.WrappedKey, cfg.KMSKeyID(), cfg.TenantID(), cfg.AccountID())
	if err != nil {
		return fmt.Errorf("app: unwrap the account key: %w", err)
	}
	defer master.Wipe()
	if r.inboxKey, err = master.Sealer(keys.LabelInboxSeal, cfg.TenantID(), cfg.AccountID()); err != nil {
		return fmt.Errorf("app: inbox sealer: %w", err)
	}
	device, err := master.Sealer(keys.LabelDeviceStore, cfg.TenantID(), cfg.AccountID())
	if err != nil {
		return fmt.Errorf("app: device-store sealer: %w", err)
	}
	redact, err := master.Subkey(keys.LabelLogRedact)
	if err != nil {
		return fmt.Errorf("app: log-redact key: %w", err)
	}
	logx.SetRedactKey(redact)
	clear(redact)
	if r.kv, err = st.DeviceStore(device); err != nil {
		return fmt.Errorf("app: device store: %w", err)
	}
	return nil
}

func (r *runner) newAWSClients(c *cleanup) *awsconf.Clients {
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          16,
		MaxIdleConnsPerHost:   4,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	c.push(tr.CloseIdleConnections)
	endpoint := r.cfg.AWSEndpointURL()
	return awsconf.New(awsconf.Config{
		Region:      r.cfg.AWSRegion(),
		BusName:     r.cfg.EventBus(),
		Endpoints:   awsconf.Endpoints{EventBridge: endpoint, KMS: endpoint},
		Credentials: r.deps.credentials,
		HTTPClient:  &http.Client{Transport: tr, Timeout: 30 * time.Second},
	})
}

func (r *runner) startTransports(_ context.Context, c *cleanup) error {
	cfg := r.cfg
	r.transport = publisher.New(bus.New(r.aws), publisher.Options{
		OnDrop: func(_ string, err error) {
			r.log.Warn("bus event dropped", slog.String("event", "bus_drop"), slog.String("error_type", fmt.Sprintf("%T", errors.Unwrap(err))))
		},
	})
	closeTransport := once(func() { _ = r.transport.Close() })
	c.push(closeTransport)
	pub, err := events.New(events.Options{
		Bus:           busAdapter{pub: r.transport, group: cfg.AccountID()},
		TenantID:      cfg.TenantID(),
		AccountID:     cfg.AccountID(),
		RunnerVersion: r.info.Version,
		Metrics:       events.NewMetrics(r.reg),
		Logger:        r.log,
	})
	if err != nil {
		return fmt.Errorf("app: events publisher: %w", err)
	}
	r.events = pub
	closeEvents := once(func() { _ = pub.Close() })
	c.push(closeEvents)
	r.flushEvents = func(ctx context.Context) {
		if err := pub.Flush(ctx); err != nil {
			r.log.Warn("events not flushed", slog.String("event", "events_flush"), slog.String("error", err.Error()))
		}
		closeEvents()
		if err := r.transport.Flush(ctx); err != nil {
			r.log.Warn("bus not flushed", slog.String("event", "bus_flush"), slog.String("error", err.Error()))
		}
		closeTransport()
	}
	return nil
}

func (r *runner) versionInfo() rpc.VersionInfo {
	name := EngineNameReal
	if r.cfg.Engine() == config.EngineFake {
		name = EngineNameFake
	}
	return rpc.VersionInfo{Version: r.info.Version, Commit: r.info.Revision, Engine: name, ProtocolVersion: r.info.ProtocolVersion}
}

func (r *runner) startListeners(c *cleanup) error {
	cfg := r.cfg
	r.pairing = rpc.NewPairing()
	r.ref = &engineRef{since: r.deps.now()}
	r.budget = &budgetRef{}
	var b rpc.Budget
	if _, on := cfg.SendBudget(); on {
		b = r.budget
	}
	version := r.versionInfo()
	tr, err := newTracing(context.Background(), cfg.OTLPEndpoint(), r.info.Version)
	if err != nil {
		return err
	}
	if tr != nil {
		otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
			r.log.Warn("trace export failed", slog.String("event", "trace_export_failed"), slog.String("error", err.Error()))
		}))
		var traceOnce sync.Once
		r.stopTracing = func(ctx context.Context) {
			traceOnce.Do(func() {
				if err := tr.shutdown(ctx); err != nil {
					r.log.Warn("traces not flushed", slog.String("event", "trace_flush"), slog.String("error", err.Error()))
				}
			})
		}
		c.push(func() {
			ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
			defer cancel()
			r.stopTracing(ctx)
		})
	}
	gs, err := rpc.New(rpc.Options{
		Engine:         r.ref,
		Pairing:        r.pairing,
		Token:          cfg.RunnerToken().Reveal(),
		ExpectedNumber: cfg.ExpectedNumber(),
		Version:        version,
		Budget:         b,
		Metrics:        rpc.NewMetrics(r.reg),
		Observer:       r.events,
		Logger:         r.log,
		MediaMaxBytes:  cfg.MediaMaxBytes(),
		MediaGone:      []error{gm.ErrMediaGone, fake.ErrUnknownMedia},
		MediaCorrupt:   mediaCorrupt,
		ServerOptions:  tr.serverOptions(),
	})
	if err != nil {
		return fmt.Errorf("app: gRPC server: %w", err)
	}
	hs, err := httpd.New(httpd.Options{Metrics: r.reg, Version: version.Response(), Logger: r.log})
	if err != nil {
		return fmt.Errorf("app: HTTP server: %w", err)
	}
	gl, err := r.deps.listen("tcp", cfg.GRPCAddr())
	if err != nil {
		return fmt.Errorf("app: listen for gRPC: %w", err)
	}
	hl, err := r.deps.listen("tcp", cfg.HealthAddr())
	if err != nil {
		_ = gl.Close()
		return fmt.Errorf("app: listen for HTTP: %w", err)
	}
	r.grpc, r.http = gs, hs
	r.serveErr = make(chan error, 2)
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := gs.Serve(gl); err != nil {
			r.serveErr <- fmt.Errorf("app: gRPC server: %w", err)
		}
	})
	wg.Go(func() {
		if err := hs.Serve(hl); err != nil {
			r.serveErr <- fmt.Errorf("app: HTTP server: %w", err)
		}
	})
	r.log.Info("listening", slog.String("event", "listening"), slog.String("grpc_addr", gl.Addr().String()), slog.String("health_addr", hl.Addr().String()))
	var stopOnce sync.Once
	r.stopServers = func(ctx context.Context) {
		stopOnce.Do(func() {
			gs.Shutdown(ctx)
			_ = hs.Shutdown(ctx)
			wg.Wait()
			if r.stopTracing != nil {
				r.stopTracing(ctx)
			}
		})
	}
	c.push(func() {
		ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
		defer cancel()
		r.stopServers(ctx)
	})
	return nil
}

func mediaCorrupt(err error) bool {
	return gm.MediaCorrupt(err) || errors.Is(err, fake.ErrCorruptMedia)
}

func (r *runner) startBacklog(c *cleanup) {
	gauge := r.reg.Gauge("commsbroker_runner_inbox_backlog", "Inbox rows of this account not yet taken by the reader, refreshed every 30 seconds.")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	safego.Go("app.backlog", func() {
		defer close(done)
		for {
			callCtx, stop := context.WithTimeout(ctx, BacklogEvery)
			n, err := r.store.InboxBacklog(callCtx)
			stop()
			switch {
			case err == nil:
				gauge.Set(float64(n))
			case ctx.Err() == nil:
				r.log.Warn("inbox backlog not read", slog.String("event", "backlog_failed"), slog.String("error", err.Error()))
			}
			select {
			case <-ctx.Done():
				return
			case <-r.deps.clock.After(BacklogEvery):
			}
		}
	})
	r.stopBacklog = once(func() {
		cancel()
		<-done
	})
	c.push(r.stopBacklog)
}

func (r *runner) newClient(blob []byte) (engine.Client, error) {
	if r.cfg.Engine() != config.EngineFake {
		c, err := gm.New(gm.Options{Session: blob, Logger: r.log.With(slog.String("component", "gm"))})
		if err != nil {
			return nil, fmt.Errorf("app: libgm client from the stored session: %w", err)
		}
		return c, nil
	}
	script, err := r.fakeScript()
	if err != nil {
		return nil, err
	}
	c, err := fake.New(script, fake.Options{Owner: r.owner(), Session: blob})
	if err != nil {
		return nil, fmt.Errorf("app: fake client: %w", err)
	}
	return c, nil
}

func (r *runner) owner() string { return "+" + r.cfg.ExpectedNumber() }

func (r *runner) fakeScript() (*fake.Script, error) {
	src, inline := r.cfg.FakeScript()
	var (
		s   *fake.Script
		err error
	)
	switch {
	case src == "":
		return fake.DefaultScript(), nil
	case inline:
		s, err = fake.ParseScript([]byte(src))
	default:
		s, err = fake.LoadScript(src)
	}
	if err != nil {
		return nil, fmt.Errorf("app: CB_FAKE_SCRIPT: %w", err)
	}
	return s, nil
}

func (r *runner) restoreBudget(ctx context.Context) error {
	limits, on := r.cfg.SendBudget()
	if !on {
		return nil
	}
	b, err := budget.New(limits)
	if err != nil {
		return fmt.Errorf("app: send budget: %w", err)
	}
	state := r.kv.State()
	old, ok, err := state.Get(ctx, stateSendBudget)
	if err != nil {
		return fmt.Errorf("app: read the send budget: %w", err)
	}
	if ok {
		if err := b.Restore(budget.State(old)); err != nil {
			r.log.Warn("stored send budget ignored", slog.String("event", "budget_reset"), slog.String("error", err.Error()))
		}
	}
	r.budget.b.Store(&persistedBudget{
		b: b,
		save: func(s budget.State) error {
			return r.fence.do(func() error {
				ctx, cancel := context.WithTimeout(r.fence.ctx, persistTimeout)
				defer cancel()
				return state.Put(ctx, stateSendBudget, s)
			})
		},
		onErr: func(err error) {
			r.log.Error("send budget not saved", slog.String("event", "budget_save_failed"), slog.String("error", err.Error()))
		},
	})
	return nil
}

func (r *runner) serve(ctx context.Context, c *cleanup, l *lease) error {
	blob, _, err := r.kv.Session().Load(ctx)
	if err != nil {
		return fmt.Errorf("app: load the session: %w", err)
	}
	client, err := r.newClient(blob)
	if err != nil {
		return err
	}
	saver := &sessionSaver{client: client, kv: r.kv, fence: r.fence, log: r.log}
	recent := 0
	if r.cfg.RestartBudget() {
		if err := r.fence.do(func() (err error) {
			recent, err = recordStart(ctx, r.kv.State(), r.deps.now())
			return err
		}); err != nil {
			return err
		}
	}
	r.reg.Counter("commsbroker_runner_starts_total", "Starts of the protocol session by this process.").Inc()
	if err := r.restoreBudget(ctx); err != nil {
		return err
	}
	writer, err := inbox.New(inbox.Options{
		Sealer:   r.inboxKey,
		Appender: inboxAppender{store: r.store},
		Links:    links.New(directChats{chats: r.kv.DirectChats()}),
		Metrics:  newInboxMetrics(r.reg, r.log),
		Timeout:  InboxTimeout,
		Context:  r.fence.ctx,
	})
	if err != nil {
		return fmt.Errorf("app: inbox writer: %w", err)
	}
	tee, err := events.NewTee(saver, r.pairing, r.events, newObserver(r.log, r.reg))
	if err != nil {
		return fmt.Errorf("app: notifier: %w", err)
	}
	eng, err := engine.New(engine.Options{Client: client, Owner: r.owner(), Notifier: tee, Sink: r.fence.sink(writer.Handle), Logger: r.log, Metrics: r.reg})
	if err != nil {
		return fmt.Errorf("app: engine: %w", err)
	}
	c.push(eng.Stop)
	keepCtx, stopKeep := context.WithCancel(context.Background())
	lost := make(chan error, 1)
	safego.Go("app.lease", func() { lost <- l.hold(keepCtx, r.fence) })
	c.push(func() {
		stopKeep()
		if err := <-lost; err != nil {
			r.log.Debug("lease keeper ended", slog.String("event", "lease_keeper_ended"), slog.String("error", err.Error()))
		}
	})
	if err := eng.Start(context.Background(), recent); err != nil {
		return fmt.Errorf("app: start the engine: %w", err)
	}
	r.ref.e.Store(eng)
	r.log.Info("engine started", slog.String("event", "engine_started"), slog.Int("recent_starts", recent))
	select {
	case <-ctx.Done():
		return r.drain(eng, saver, l, stopKeep, lost)
	case err := <-lost:
		lost <- err
		return r.leaseLost(eng, err)
	case err := <-r.serveErr:
		r.fence.close(context.Background())
		eng.Stop()
		return err
	}
}

func (r *runner) leaseLost(eng *engine.Engine, cause error) error {
	fenced := r.fence.close(context.Background())
	eng.Stop()
	r.reportLoss("the lease ended, the session is closed", fenced, cause)
	ctx, cancel := context.WithTimeout(context.Background(), failFlushWindow)
	defer cancel()
	r.stopServers(ctx)
	r.flushEvents(ctx)
	return cause
}

func (r *runner) reportLoss(msg string, fenced closure, cause error) {
	if !fenced.Held {
		r.log.Error("a write outlived its deadline, the fence is not confirmed closed", slog.String("event", "fence_timeout"))
	}
	r.log.Error(msg, slog.String("event", "lease_lost"), slog.String("error", cause.Error()), slog.Time("fenced_at", fenced.At), slog.Int64("writes", fenced.Writes))
}

func (r *runner) drainIdle() error {
	ctx, cancel := context.WithTimeout(context.Background(), r.cfg.DrainTimeout())
	defer cancel()
	r.log.Info("draining before the lease was acquired", slog.String("event", "drain"))
	r.stopServers(ctx)
	r.flushEvents(ctx)
	if r.store != nil {
		r.store.Close()
	}
	r.log.Info("drained", slog.String("event", "drained"))
	return nil
}

func (r *runner) drain(eng *engine.Engine, saver *sessionSaver, l *lease, stopKeep context.CancelFunc, lost chan error) error {
	started := r.deps.now()
	ctx, cancel := context.WithTimeout(context.Background(), r.cfg.DrainTimeout())
	defer cancel()
	r.log.Info("draining", slog.String("event", "drain"))
	clean := true
	if err := eng.Drain(ctx); err != nil {
		clean = false
		r.fence.close(ctx)
		r.log.Warn("events still in flight at the drain deadline", slog.String("event", "drain_timeout"), slog.Int("pending", eng.Pending()))
	}
	r.grpc.Shutdown(ctx)
	var leaseErr error
	keeperDone := false
	select {
	case leaseErr = <-lost:
		keeperDone = true
	default:
	}
	if clean && leaseErr == nil {
		if err := saver.save(ctx, false); err != nil {
			clean = false
			r.log.Error("session not saved at drain", slog.String("event", "session_save_failed"), slog.String("error", err.Error()))
		}
	}
	stopKeep()
	if !keeperDone {
		leaseErr = <-lost
	}
	lost <- nil
	fenced := r.fence.close(ctx)
	if leaseErr != nil {
		clean = false
		r.reportLoss("the lease ended during the drain", fenced, leaseErr)
	}
	if clean {
		if err := l.release(ctx); err != nil {
			r.log.Warn("lease not released", slog.String("event", "lease_release_failed"), slog.String("error", err.Error()))
		}
	}
	eng.Stop()
	r.flushEvents(ctx)
	r.stopServers(ctx)
	r.stopBacklog()
	r.store.Close()
	r.log.Info("drained", slog.String("event", "drained"), slog.Bool("clean", clean), slog.Duration("took", r.deps.now().Sub(started)))
	return leaseErr
}
