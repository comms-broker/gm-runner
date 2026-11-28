package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/comms-broker/gm-runner/internal/buildinfo"
)

func TestVersionFlag(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run([]string{"-version"}, &out, &errOut); code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	for _, want := range []string{"gm-runner " + buildinfo.Read().Version, "commit ", "licence AGPL-3.0-or-later", "source https://github.com/comms-broker/gm-runner"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("-version output lacks %q:\n%s", want, out.String())
		}
	}
}

func TestMissingConfigurationExitsWithUsage(t *testing.T) {
	for _, name := range []string{"CB_TENANT_ID", "CB_ACCOUNT_ID", "CB_RUNNER_TOKEN", "CB_DATABASE_URL"} {
		t.Setenv(name, "")
	}
	var out, errOut bytes.Buffer
	if code := run(nil, &out, &errOut); code != 2 || !strings.Contains(errOut.String(), "CB_TENANT_ID") {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	if code := run([]string{"-no-such-flag"}, &out, &errOut); code != 2 {
		t.Fatalf("an unknown flag exited %d", code)
	}
}

func TestHealthcheck(t *testing.T) {
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(status)
	}))
	defer srv.Close()
	t.Setenv("CB_HEALTH_ADDR", strings.TrimPrefix(srv.URL, "http://"))
	var out, errOut bytes.Buffer
	if code := run([]string{"healthcheck"}, &out, &errOut); code != 0 {
		t.Fatalf("healthy: exit %d: %s", code, errOut.String())
	}
	status = http.StatusServiceUnavailable
	if code := run([]string{"healthcheck"}, &out, &errOut); code != 1 {
		t.Fatalf("unhealthy: exit %d", code)
	}
	t.Setenv("CB_HEALTH_ADDR", "127.0.0.1:1")
	if code := run([]string{"healthcheck"}, &out, &errOut); code != 1 {
		t.Fatalf("nothing listening: exit %d", code)
	}
	t.Setenv("CB_HEALTH_ADDR", "no-port")
	if code := run([]string{"healthcheck"}, &out, &errOut); code != 1 {
		t.Fatalf("malformed address: exit %d", code)
	}
}
