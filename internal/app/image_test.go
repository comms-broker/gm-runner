package app

import (
	"io"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/rpc"
)

const testImage = "comms-broker/gm-runner:apptest"

func docker(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestImageStartsAnswersAndStopsOnSIGTERM(t *testing.T) {
	t.Parallel()
	root, err := moduleRoot()
	if err != nil {
		t.Fatal(err)
	}
	build := exec.Command("docker", "build", "-q", "--build-arg", "VERSION=v0.0.0-apptest", "--build-arg", "REVISION=apptest", "-t", testImage, root)
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("docker build: %v\n%s", err, out)
	}
	size, err := strconv.ParseInt(docker(t, "image", "inspect", "--format", "{{.Size}}", testImage), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("image %s: %.1f MiB", testImage, float64(size)/(1<<20))
	if user := docker(t, "image", "inspect", "--format", "{{.Config.User}}", testImage); user != "65532:65532" {
		t.Fatalf("image user %q", user)
	}
	if files := docker(t, "run", "--rm", "--entrypoint", "/gm-runner", testImage, "-version"); !strings.Contains(files, "v0.0.0-apptest") || !strings.Contains(files, "commit apptest") {
		t.Fatalf("-version in the image: %s", files)
	}

	e := newEnv(t)
	args := []string{"run", "-d", "--network", "host"}
	for _, kv := range e.processEnv() {
		if !strings.HasPrefix(kv, "PATH=") {
			args = append(args, "-e", kv)
		}
	}
	id := docker(t, append(args, testImage)...)
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", id).Run() })
	logs := func() string {
		out, _ := exec.Command("docker", "logs", id).CombinedOutput()
		return string(out)
	}
	ports := map[string]string{}
	eventually(t, "the container to listen", func() bool {
		for _, m := range portRe.FindAllStringSubmatch(logs(), -1) {
			ports[m[1]] = m[2]
		}
		return len(ports) == 2
	})
	in := &instance{t: t, out: &syncBuffer{}, httpAddr: "127.0.0.1:" + ports["health"]}
	eventually(t, "the container's engine", func() bool { return strings.Contains(logs(), `"event":"engine_started"`) })
	if h := in.get("/healthz"); h.StatusCode != http.StatusOK {
		t.Fatalf("/healthz = %d", h.StatusCode)
	}
	v := in.get("/version")
	body, _ := io.ReadAll(v.Body)
	var version runnerv1.VersionResponse
	if err := protojson.Unmarshal(body, &version); err != nil || version.GetVersion() != "v0.0.0-apptest" || version.GetCommit() != "apptest" || version.GetEngine() != EngineNameFake {
		t.Fatalf("/version = %s: %v", body, err)
	}
	if src := in.get("/source"); src.StatusCode/100 != 3 || src.Header.Get("Location") != rpc.SourceURL {
		t.Fatalf("/source = %d %q", src.StatusCode, src.Header.Get("Location"))
	}
	began := time.Now()
	docker(t, "stop", "--time", "60", id)
	if code := docker(t, "inspect", "--format", "{{.State.ExitCode}}", id); code != "0" {
		t.Fatalf("exit code after SIGTERM %s\n%s", code, logs())
	}
	if !strings.Contains(logs(), `"event":"drained"`) {
		t.Fatalf("no drain in the logs:\n%s", logs())
	}
	t.Logf("the container drained and exited 0 in %v", time.Since(began).Round(time.Millisecond))
}
