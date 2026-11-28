package awsconf_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"testing"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/credentials"
	smithy "github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/comms-broker/gm-runner/internal/transport"
	"github.com/comms-broker/gm-runner/internal/transport/awsconf"
	"github.com/comms-broker/gm-runner/internal/transport/bus"
	"github.com/comms-broker/gm-runner/pkg/awstest"
)

func responseError(status int) error {
	return &awshttp.ResponseError{ResponseError: &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
		Err:      errors.New("http failure"),
	}}
}

func TestClassify(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		retryable bool
	}{
		{"canceled", context.Canceled, true},
		{"deadline", fmt.Errorf("op: %w", context.DeadlineExceeded), true},
		{"throttling", &smithy.GenericAPIError{Code: "ThrottlingException"}, true},
		{"request throttled", &smithy.GenericAPIError{Code: "RequestThrottled"}, true},
		{"kms throttled", &smithy.GenericAPIError{Code: "KmsThrottled"}, true},
		{"slow down", &smithy.GenericAPIError{Code: "SlowDown"}, true},
		{"internal", &smithy.GenericAPIError{Code: "InternalError"}, true},
		{"access denied", &smithy.GenericAPIError{Code: "AccessDenied"}, false},
		{"kms internal", &smithy.GenericAPIError{Code: "KMSInternalException"}, true},
		{"kms dependency timeout", &smithy.GenericAPIError{Code: "DependencyTimeoutException"}, true},
		{"kms key unavailable", &smithy.GenericAPIError{Code: "KeyUnavailableException"}, true},
		{"kms incorrect key", &smithy.GenericAPIError{Code: "IncorrectKeyException"}, false},
		{"kms invalid ciphertext", &smithy.GenericAPIError{Code: "InvalidCiphertextException"}, false},
		{"kms disabled key", &smithy.GenericAPIError{Code: "DisabledException"}, false},
		{"resource missing", &smithy.GenericAPIError{Code: "ResourceNotFoundException"}, false},
		{"http 503", responseError(503), true},
		{"http 500", responseError(500), true},
		{"http 429", responseError(429), true},
		{"http 403", responseError(403), false},
		{"connection refused", &net.OpError{Op: "dial", Err: errors.New("connection refused")}, true},
		{"plain", errors.New("bad input"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := awsconf.Classify("op", tc.err)
			if transport.IsRetryable(got) != tc.retryable || !errors.Is(got, tc.err) {
				t.Fatalf("Classify(%v) = %v, want retryable=%v", tc.err, got, tc.retryable)
			}
		})
	}
	if awsconf.Classify("op", nil) != nil {
		t.Fatal("Classify(nil) != nil")
	}
}

func TestClientsAreLazyAndShared(t *testing.T) {
	c := awsconf.New(awsconf.Config{Region: "eu-west-1", Credentials: credentials.NewStaticCredentialsProvider("a", "b", "")})
	ctx := context.Background()
	eb, err := c.EventBridge(ctx)
	if err != nil {
		t.Fatal(err)
	}
	eb2, _ := c.EventBridge(ctx)
	k, _ := c.KMS(ctx)
	k2, _ := c.KMS(ctx)
	if eb != eb2 || k != k2 {
		t.Fatal("a client was constructed twice")
	}
	if eb.Options().HTTPClient != k.Options().HTTPClient {
		t.Fatal("clients do not share one HTTP client")
	}
}

func TestMissingRegionIsPermanent(t *testing.T) {
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	t.Setenv("AWS_CONFIG_FILE", t.TempDir()+"/none")
	_, err := awsconf.New(awsconf.Config{}).KMS(context.Background())
	if !transport.IsPermanent(err) {
		t.Fatalf("error = %v", err)
	}
}

func putVia(t *testing.T, cfg awsconf.Config) {
	t.Helper()
	cfg.BusName = "b"
	cfg.MaxAttempts = 1
	cfg.Credentials = credentials.NewStaticCredentialsProvider("a", "b", "")
	ev := transport.Event{Source: "gm.runner", DetailType: "t", Detail: []byte(`{}`)}
	if err := bus.New(awsconf.New(cfg)).Put(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
}

func TestEndpointPrecedence(t *testing.T) {
	global, service, explicit := awstest.New(), awstest.New(), awstest.New()
	defer global.Close()
	defer service.Close()
	defer explicit.Close()
	t.Setenv("AWS_REGION", "eu-central-1")
	t.Setenv("AWS_ENDPOINT_URL", global.URL())
	t.Setenv("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "")

	putVia(t, awsconf.Config{})
	if global.Requests() != 1 {
		t.Fatalf("AWS_ENDPOINT_URL not honoured: global=%d", global.Requests())
	}

	t.Setenv("AWS_ENDPOINT_URL_EVENTBRIDGE", service.URL())
	putVia(t, awsconf.Config{})
	if service.Requests() != 1 || global.Requests() != 1 {
		t.Fatalf("AWS_ENDPOINT_URL_EVENTBRIDGE not preferred: service=%d global=%d", service.Requests(), global.Requests())
	}

	putVia(t, awsconf.Config{Endpoints: awsconf.Endpoints{EventBridge: explicit.URL()}})
	if explicit.Requests() != 1 || service.Requests() != 1 {
		t.Fatalf("explicit endpoint not preferred: explicit=%d service=%d", explicit.Requests(), service.Requests())
	}
}

type countingTransport struct {
	base  http.RoundTripper
	calls int
}

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.calls++
	return c.base.RoundTrip(r)
}

func TestCallerHTTPClientIsUsed(t *testing.T) {
	srv := awstest.New()
	defer srv.Close()
	tr := &countingTransport{base: &http.Transport{}}
	cfg := awsconf.Config{
		Region:      "eu-central-1",
		BusName:     "b",
		Endpoints:   awsconf.Endpoints{EventBridge: srv.URL()},
		Credentials: credentials.NewStaticCredentialsProvider("a", "b", ""),
		HTTPClient:  &http.Client{Transport: tr},
		MaxAttempts: 1,
	}
	ev := transport.Event{Source: "gm.runner", DetailType: "t", Detail: []byte(`{}`)}
	if err := bus.New(awsconf.New(cfg)).Put(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	if tr.calls != 1 || srv.Requests() != 1 {
		t.Fatalf("the caller's client sent %d requests, the server saw %d", tr.calls, srv.Requests())
	}
}
