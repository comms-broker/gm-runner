// SPDX-License-Identifier: Apache-2.0

package suite

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const (
	startTimeout = 60 * time.Second
	rpcTimeout   = 20 * time.Second
	killTimeout  = 30 * time.Second

	minListenPort = 10000
)

type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type Runner struct {
	t          *testing.T
	a          *Account
	name       string
	grpcAddr   string
	healthAddr string
	stdout     *logBuffer
	stderr     *logBuffer
	cmd        *exec.Cmd
	container  string
	started    time.Time

	done     chan struct{}
	exitCode int
	exitedAt time.Time

	conn   *grpc.ClientConn
	Client runnerv1.RunnerServiceClient
}

var handedOut = struct {
	sync.Mutex
	addrs map[string]bool
}{addrs: map[string]bool{}}

func ephemeralPorts() (lo, hi int) {
	if raw, err := os.ReadFile("/proc/sys/net/ipv4/ip_local_port_range"); err == nil {
		if f := strings.Fields(string(raw)); len(f) == 2 {
			l, err1 := strconv.Atoi(f[0])
			h, err2 := strconv.Atoi(f[1])
			if err1 == nil && err2 == nil && 0 < l && l <= h {
				return l, h
			}
		}
	}
	return 32768, 60999
}

// freeAddr picks ports outside the ephemeral range, so no outgoing connection takes one first.
func freeAddr(t testing.TB) string {
	handedOut.Lock()
	defer handedOut.Unlock()
	lo, hi := ephemeralPorts()
	first, last := minListenPort, lo-1
	if last-first < 1000 {
		first, last = hi+1, 65535
	}
	if last-first < 1000 {
		t.Fatalf("the ephemeral port range %d-%d leaves no room for listen ports", lo, hi)
	}
	for range 10000 {
		addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(first+rand.IntN(last-first+1)))
		if handedOut.addrs[addr] {
			continue
		}
		ln, err := new(net.ListenConfig).Listen(context.Background(), "tcp", addr)
		if err != nil {
			continue
		}
		_ = ln.Close()
		handedOut.addrs[addr] = true
		return addr
	}
	t.Fatalf("no free listen port in %d-%d", first, last)
	return ""
}

func (a *Account) env(sc Scenario, grpcAddr, healthAddr string) map[string]string {
	w := a.w
	env := map[string]string{
		"CB_TENANT_ID": a.Tenant, "CB_ACCOUNT_ID": a.ID, "CB_CHANNEL": w.p.ChannelName, "CB_ENGINE": "fake",
		"CB_EXPECTED_NUMBER": a.Number, "CB_GRPC_ADDR": grpcAddr, "CB_HEALTH_ADDR": healthAddr,
		"CB_RUNNER_TOKEN": a.Token, "CB_DATABASE_URL": a.DSN(), "CB_EVENT_BUS": busName, "CB_BUCKET": bucketName,
		"CB_KMS_KEY_ID": kmsKeyID, "AWS_REGION": awsRegion, "AWS_ENDPOINT_URL": w.awsURL,
		"AWS_ACCESS_KEY_ID": "AKIDCONFORMANCE", "AWS_SECRET_ACCESS_KEY": "conformance-secret", "AWS_EC2_METADATA_DISABLED": "true",
		"CB_S3_PATH_STYLE": "1",
	}
	if len(sc.Script) > 0 {
		env["CB_FAKE_SCRIPT"] = string(sc.Script)
	}
	return env
}

const (
	inlineScriptMax = 32 << 10
	scriptInImage   = "/tmp/cb-conformance-script.json"
)

type startOptions struct {
	env      map[string]string
	noHealth bool
}

func (a *Account) start(t *testing.T, sc Scenario, o startOptions) *Runner {
	t.Helper()
	w := a.w
	r := &Runner{t: t, a: a, grpcAddr: freeAddr(t), healthAddr: freeAddr(t), stdout: &logBuffer{}, stderr: &logBuffer{}, done: make(chan struct{}), started: time.Now()}
	env := a.env(sc, r.grpcAddr, r.healthAddr)
	for k, v := range o.env {
		if v == "" {
			delete(env, k)
		} else {
			env[k] = v
		}
	}
	a.addSensitive(sc.Sensitive...)
	var scriptFile string
	if len(sc.Script) > inlineScriptMax {
		scriptFile = filepath.Join(t.TempDir(), "script.json")
		if err := os.WriteFile(scriptFile, sc.Script, 0o644); err != nil {
			t.Fatal(err)
		}
		env["CB_FAKE_SCRIPT"] = scriptFile
	}
	if w.p.Target.Image != "" {
		r.container = "cb-conformance-" + randomHex(t, 6)
		r.name = r.container
		args := []string{"run", "--rm", "--name", r.container, "--network", "host"}
		if scriptFile != "" {
			args = append(args, "-v", scriptFile+":"+scriptInImage+":ro")
			env["CB_FAKE_SCRIPT"] = scriptInImage
		}
		for _, k := range slices.Sorted(maps.Keys(env)) {
			args = append(args, "-e", k)
		}
		r.cmd = exec.CommandContext(context.Background(), "docker", append(args, w.p.Target.Image)...)
		r.cmd.Env = os.Environ()
	} else {
		r.cmd = exec.CommandContext(context.Background(), w.p.Target.Binary)
		r.cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "CB_TMP_DIR=" + t.TempDir()}
	}
	for _, k := range slices.Sorted(maps.Keys(env)) {
		r.cmd.Env = append(r.cmd.Env, k+"="+env[k])
	}
	r.cmd.Stdout, r.cmd.Stderr = r.stdout, r.stderr
	if err := r.cmd.Start(); err != nil {
		t.Fatalf("start the runner: %v", err)
	}
	if r.name == "" {
		r.name = "pid " + strconv.Itoa(r.cmd.Process.Pid)
	}
	go func() {
		err := r.cmd.Wait()
		r.exitedAt = time.Now()
		r.exitCode = 0
		if ee, ok := errors.AsType[*exec.ExitError](err); ok {
			r.exitCode = ee.ExitCode()
		} else if err != nil {
			r.exitCode = -2
		}
		close(r.done)
	}()
	t.Cleanup(r.cleanup)
	conn, err := grpc.NewClient(r.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	r.conn, r.Client = conn, runnerv1.NewRunnerServiceClient(conn)
	if !o.noHealth {
		r.waitHealthy()
		r.waitStarted()
	}
	return r
}

func (r *Runner) waitStarted() {
	r.t.Helper()
	r.a.waitEvent(r.t, startTimeout, "the engine.state event of runner "+r.name+" after its start", func(e event) bool {
		return e.DetailType == "engine.state" && !e.GetTime().AsTime().Before(r.started)
	})
}

func (r *Runner) cleanup() {
	if r.running() {
		r.kill(syscall.SIGKILL)
		select {
		case <-r.done:
		case <-time.After(killTimeout):
			r.t.Errorf("runner %s did not exit after SIGKILL", r.name)
		}
	}
	_ = r.conn.Close()
	stdout, stderr := r.stdout.String(), r.stderr.String()
	for _, s := range r.a.sensitiveValues() {
		if len(s) < 6 {
			continue
		}
		if strings.Contains(stdout+stderr, s) {
			r.t.Errorf("the output of runner %s contains %q, which must never be logged", r.name, s)
		}
		for _, e := range r.a.w.aws.Entries() {
			if strings.Contains(e.Detail, r.a.ID) && strings.Contains(e.Detail, s) {
				r.t.Errorf("an event of account %s contains %q: %s", r.a.ID, s, e.Detail)
			}
		}
	}
	r.checkJSONLogs(stdout)
	if r.t.Failed() {
		r.t.Logf("stdout of runner %s (account %s):\n%s\nstderr:\n%s", r.name, r.a.ID, stdout, stderr)
	}
}

func (r *Runner) checkJSONLogs(logs string) {
	sc := bufio.NewScanner(strings.NewReader(logs))
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if !strings.HasPrefix(line, "{") || !strings.HasSuffix(line, "}") {
			r.t.Errorf("runner %s wrote a log line that is not JSON: %q", r.name, line)
			return
		}
	}
}

func (r *Runner) running() bool {
	select {
	case <-r.done:
		return false
	default:
		return true
	}
}

func (r *Runner) kill(sig syscall.Signal) {
	if r.container != "" {
		name := map[syscall.Signal]string{syscall.SIGKILL: "KILL", syscall.SIGTERM: "TERM", syscall.SIGINT: "INT"}[sig]
		out, err := exec.CommandContext(context.Background(), "docker", "kill", "--signal", name, r.container).CombinedOutput()
		if err != nil && r.running() {
			r.t.Logf("docker kill %s %s: %v: %s", name, r.container, err, out)
		}
		return
	}
	_ = r.cmd.Process.Signal(sig)
}

func (r *Runner) Signal(sig syscall.Signal) { r.kill(sig) }

func (r *Runner) waitExit(timeout time.Duration) (int, time.Duration, bool) {
	start := time.Now()
	select {
	case <-r.done:
		return r.exitCode, time.Since(start), true
	case <-time.After(timeout):
		return 0, time.Since(start), false
	}
}

func (r *Runner) mustExit(timeout time.Duration) int {
	r.t.Helper()
	code, _, ok := r.waitExit(timeout)
	if !ok {
		r.t.Fatalf("runner %s did not exit within %s", r.name, timeout)
	}
	return code
}

func (r *Runner) stop() {
	r.t.Helper()
	r.kill(syscall.SIGTERM)
	if code := r.mustExit(2 * time.Minute); code != 0 {
		r.t.Fatalf("runner %s exited %d after SIGTERM, want 0", r.name, code)
	}
}

func (r *Runner) crash() {
	r.t.Helper()
	r.kill(syscall.SIGKILL)
	r.mustExit(killTimeout)
}

func (r *Runner) waitHealthy() {
	r.t.Helper()
	deadline := time.Now().Add(startTimeout)
	for {
		code, _, err := r.get("/healthz")
		if err == nil && code == http.StatusOK {
			return
		}
		if !r.running() {
			r.t.Fatalf("runner %s exited with %d before /healthz answered", r.name, r.exitCode)
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("runner %s: /healthz did not answer 200 within %s (last: %d, %v)", r.name, startTimeout, code, err)
		}
		time.Sleep(pollEvery)
	}
}

func (r *Runner) ctx() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+r.a.Token), cancel
}

func (r *Runner) streamCtx() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+r.a.Token), cancel
}

func (r *Runner) state() (*runnerv1.EngineStatus, error) {
	ctx, cancel := r.ctx()
	defer cancel()
	resp, err := r.Client.GetState(ctx, &runnerv1.GetStateRequest{})
	if err != nil {
		return nil, err
	}
	return resp.GetStatus(), nil
}

func (r *Runner) get(path string) (int, string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+r.healthAddr+path, nil)
	if err != nil {
		return 0, "", err
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	var b bytes.Buffer
	_, err = b.ReadFrom(resp.Body)
	return resp.StatusCode, b.String(), err
}

func (r *Runner) memory() (rss, hwm int64) {
	r.t.Helper()
	if r.container != "" {
		out, err := exec.CommandContext(context.Background(), "docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", r.container).Output()
		if err != nil {
			r.t.Fatalf("docker stats: %v", err)
		}
		used, _, _ := strings.Cut(strings.TrimSpace(string(out)), "/")
		n, err := parseSize(strings.TrimSpace(used))
		if err != nil {
			r.t.Fatalf("docker stats memory %q: %v", out, err)
		}
		return n, r.containerPeak()
	}
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", r.cmd.Process.Pid))
	if err != nil {
		r.t.Fatalf("read the runner's /proc status: %v", err)
	}
	for _, line := range strings.Split(string(raw), "\n") {
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		fields := strings.Fields(value)
		if len(fields) != 2 || fields[1] != "kB" {
			continue
		}
		kb, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil {
			continue
		}
		switch name {
		case "VmRSS":
			rss = kb << 10
		case "VmHWM":
			hwm = kb << 10
		}
	}
	if rss == 0 || hwm == 0 {
		r.t.Fatalf("no VmRSS or VmHWM in /proc/%d/status", r.cmd.Process.Pid)
	}
	return rss, hwm
}

func (r *Runner) containerPeak() int64 {
	r.t.Helper()
	pid, err := exec.CommandContext(context.Background(), "docker", "inspect", "--format", "{{.State.Pid}}", r.container).Output()
	if err != nil {
		r.t.Fatalf("docker inspect: %v", err)
	}
	cgroups, err := os.ReadFile("/proc/" + strings.TrimSpace(string(pid)) + "/cgroup")
	if err != nil {
		r.t.Fatalf("read the cgroup of the container's process %s: %v", strings.TrimSpace(string(pid)), err)
	}
	var files []string
	for _, line := range strings.Split(strings.TrimSpace(string(cgroups)), "\n") {
		parts := strings.SplitN(line, ":", 3)
		if len(parts) != 3 {
			continue
		}
		switch {
		case parts[0] == "0" && parts[1] == "":
			files = append(files, filepath.Join("/sys/fs/cgroup", parts[2], "memory.peak"))
		case slices.Contains(strings.Split(parts[1], ","), "memory"):
			files = append(files, filepath.Join("/sys/fs/cgroup/memory", parts[2], "memory.max_usage_in_bytes"))
		}
	}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		peak, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
		if err != nil {
			r.t.Fatalf("%s holds %q: %v", f, raw, err)
		}
		return peak
	}
	r.t.Fatalf("no readable memory.peak (cgroup v2) or memory.max_usage_in_bytes (cgroup v1) among %v for /proc/%s/cgroup:\n%s", files, strings.TrimSpace(string(pid)), cgroups)
	return 0
}

func parseSize(s string) (int64, error) {
	units := []struct {
		suffix string
		mult   float64
	}{{"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}, {"GB", 1e9}, {"MB", 1e6}, {"kB", 1e3}, {"B", 1}}
	for _, u := range units {
		if num, ok := strings.CutSuffix(s, u.suffix); ok {
			f, err := strconv.ParseFloat(strings.TrimSpace(num), 64)
			return int64(f * u.mult), err
		}
	}
	return 0, fmt.Errorf("unknown size %q", s)
}
