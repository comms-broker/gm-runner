package app

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/testdb"
)

const memoryCeiling = 128 << 20

var (
	binaryOnce sync.Once
	binaryPath string
	binaryErr  error
	portRe     = regexp.MustCompile(`"(grpc|health)_addr":"[^"]*:(\d+)"`)
)

func moduleRoot() (string, error) {
	fixture, err := testdb.FixturePath()
	if err != nil {
		return "", err
	}
	return filepath.Dir(filepath.Dir(filepath.Dir(fixture))), nil
}

func buildBinary(t *testing.T) string {
	t.Helper()
	binaryOnce.Do(func() {
		root, err := moduleRoot()
		if err != nil {
			binaryErr = err
			return
		}
		dir, err := os.MkdirTemp("", "gm-runner-bin-")
		if err != nil {
			binaryErr = err
			return
		}
		binaryPath = filepath.Join(dir, "gm-runner")
		cmd := exec.Command("go", "build", "-trimpath", "-o", binaryPath, "./cmd/gm-runner")
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		if out, err := cmd.CombinedOutput(); err != nil {
			binaryErr = fmt.Errorf("go build: %w\n%s", err, out)
		}
	})
	if binaryErr != nil {
		t.Fatal(binaryErr)
	}
	return binaryPath
}

type child struct {
	t      *testing.T
	cmd    *exec.Cmd
	out    *syncBuffer
	exited chan error
	ports  map[string]string
	conn   *grpc.ClientConn
	client runnerv1.RunnerServiceClient
}

func (e *env) processEnv() []string {
	vars := []string{"PATH=" + os.Getenv("PATH"), "AWS_ACCESS_KEY_ID=AKIDTEST", "AWS_SECRET_ACCESS_KEY=secret-test", "AWS_EC2_METADATA_DISABLED=true"}
	for k, v := range e.vars {
		vars = append(vars, k+"="+v)
	}
	return vars
}

func (e *env) spawn(t *testing.T) *child {
	t.Helper()
	cmd := exec.Command(buildBinary(t))
	cmd.Env = e.processEnv()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	c := &child{t: t, cmd: cmd, out: &syncBuffer{}, exited: make(chan error, 1), ports: map[string]string{}}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	copied := make(chan struct{})
	go func() {
		defer close(copied)
		_, _ = io.Copy(c.out, bufio.NewReader(stdout))
	}()
	go func() {
		<-copied
		c.exited <- cmd.Wait()
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		if c.conn != nil {
			_ = c.conn.Close()
		}
	})
	deadline := time.Now().Add(60 * time.Second)
	for len(c.ports) < 2 {
		for _, line := range strings.Split(c.out.String(), "\n") {
			if !strings.Contains(line, `"event":"listening"`) {
				continue
			}
			for _, m := range portRe.FindAllStringSubmatch(line, -1) {
				c.ports[m[1]] = m[2]
			}
		}
		select {
		case err := <-c.exited:
			c.exited <- err
			t.Fatalf("the child exited before listening: %v\n%s", err, c.out.String())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("the child did not listen:\n%s", c.out.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	conn, err := grpc.NewClient("passthrough:///127.0.0.1:"+c.ports["grpc"], grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	c.conn, c.client = conn, runnerv1.NewRunnerServiceClient(conn)
	return c
}

func (c *child) instance() *instance {
	return &instance{t: c.t, out: c.out, client: c.client, grpcAddr: "127.0.0.1:" + c.ports["grpc"], httpAddr: "127.0.0.1:" + c.ports["health"]}
}

func (c *child) status(field string) int64 {
	c.t.Helper()
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", c.cmd.Process.Pid))
	if err != nil {
		c.t.Fatal(err)
	}
	for _, line := range strings.Split(string(b), "\n") {
		if rest, ok := strings.CutPrefix(line, field+":"); ok {
			kb, err := strconv.ParseInt(strings.TrimSuffix(strings.TrimSpace(rest), " kB"), 10, 64)
			if err != nil {
				c.t.Fatal(err)
			}
			return kb << 10
		}
	}
	c.t.Fatalf("no %s in /proc status", field)
	return 0
}

func (c *child) signal(sig syscall.Signal) {
	c.t.Helper()
	if err := c.cmd.Process.Signal(sig); err != nil {
		c.t.Fatal(err)
	}
}

func (c *child) wait(timeout time.Duration) error {
	c.t.Helper()
	select {
	case err := <-c.exited:
		return err
	case <-time.After(timeout):
		c.t.Fatalf("the child did not exit\n%s", c.out.String())
		return nil
	}
}

func TestMemoryOfTheBinaryStaysUnder128MiB(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.vars["CB_LOG_LEVEL"] = "info"
	c := e.spawn(t)
	in := c.instance()
	eventually(t, "the child's engine", func() bool { return in.logLines("engine_started") > 0 })
	if got := in.pairQR(); got[len(got)-1].GetSucceeded() == nil {
		t.Fatalf("pairing %v", got)
	}
	in.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	var rows, stableSince = 0, time.Now()
	eventually(t, "the default script to play", func() bool {
		if n := len(e.inbox()); n != rows {
			rows, stableSince = n, time.Now()
		}
		return rows > 10 && time.Since(stableSince) > 2*time.Second
	})
	time.Sleep(10 * time.Second)
	rss, hwm := c.status("VmRSS"), c.status("VmHWM")
	t.Logf("gm-runner after pairing, %d inbox rows and 10 s idle: VmRSS %.1f MiB, VmHWM %.1f MiB", rows, float64(rss)/(1<<20), float64(hwm)/(1<<20))
	if rss >= memoryCeiling || hwm >= memoryCeiling {
		t.Fatalf("VmRSS %d or VmHWM %d bytes is at or over 128 MiB", rss, hwm)
	}
	c.signal(syscall.SIGTERM)
	if err := c.wait(time.Minute); err != nil {
		t.Fatalf("exit after SIGTERM: %v\n%s", err, c.out.String())
	}
}

func TestSecondProcessTakesOverWhenTheFirstIsKilled(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.script(pairedScript(conversation("1001", false, true, alice), map[string]any{"wait_ms": 10_000}, message("1001", "m-after", alice, "after the takeover")))
	first := e.spawn(t)
	a := first.instance()
	a.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	eventually(t, "the first process's row", func() bool { return len(e.inbox()) == 1 })
	second := e.spawn(t)
	b := second.instance()
	eventually(t, "the second process to wait", func() bool {
		return b.logLines("lease_held") > 0
	})
	if st := b.state(); st.GetState() == runnerv1.EngineState_ENGINE_STATE_CONNECTED {
		t.Fatalf("the waiting process reports %v", st)
	}
	first.signal(syscall.SIGKILL)
	if err := first.wait(10 * time.Second); err == nil {
		t.Fatal("the killed process exited 0")
	}
	killed := time.Now()
	deadline := time.Now().Add(90 * time.Second)
	for b.logLines("engine_started") == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("the second process did not take over:\n%s", b.logs())
		}
		time.Sleep(100 * time.Millisecond)
	}
	b.waitState(runnerv1.EngineState_ENGINE_STATE_CONNECTED, 0)
	t.Logf("the second process took over %v after the kill", time.Since(killed).Round(time.Second))
	eventually(t, "the second process's row", func() bool { return len(e.inbox()) == 2 })
	if got := keysOf(e.inbox()); got[0].kind != "contact" || got[1] != (key{"message", "m-after"}) {
		t.Fatalf("rows %v; want the killed process's contact row once and the second process continuing with m-after", got)
	}
	second.signal(syscall.SIGTERM)
	if err := second.wait(time.Minute); err != nil {
		t.Fatalf("exit after SIGTERM: %v", err)
	}
}
