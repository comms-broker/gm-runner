package app

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

func TestNoTracingWithoutAnEndpoint(t *testing.T) {
	tr, err := newTracing(t.Context(), "", "v1")
	if err != nil || tr != nil || tr.serverOptions() != nil || tr.shutdown(t.Context()) != nil {
		t.Fatalf("newTracing without an endpoint = %v, %v", tr, err)
	}
}

func TestGRPCServerIsTracedWhenAnEndpointIsSet(t *testing.T) {
	t.Parallel()
	var spans atomic.Int32
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/traces" {
			spans.Add(1)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()
	e := newEnv(t)
	e.vars["OTEL_EXPORTER_OTLP_ENDPOINT"] = collector.URL
	in := e.start()
	if _, err := in.client.GetState(in.ctx(), &runnerv1.GetStateRequest{}); err != nil {
		t.Fatal(err)
	}
	if err := in.stop(); err != nil {
		t.Fatal(err)
	}
	if spans.Load() == 0 {
		t.Fatal("no trace export reached the collector")
	}
}
