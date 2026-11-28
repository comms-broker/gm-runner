package kms_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"

	"github.com/comms-broker/gm-runner/internal/transport"
	"github.com/comms-broker/gm-runner/internal/transport/awsconf"
	"github.com/comms-broker/gm-runner/internal/transport/bus"
	"github.com/comms-broker/gm-runner/internal/transport/kms"
	"github.com/comms-broker/gm-runner/pkg/awstest"
)

const keyID = "arn:aws:kms:eu-west-1:000000000000:key/0000-1111"

var accountContext = map[string]string{"cb:tenant": "ten_0123456789abcdef", "cb:account": "acc_0123456789abcdef"}

func newClient(t *testing.T) (*kms.Client, *awstest.Server) {
	t.Helper()
	srv := awstest.New()
	t.Cleanup(srv.Close)
	clients := awsconf.New(awsconf.Config{
		Region:      "eu-west-1",
		Endpoints:   awsconf.Endpoints{KMS: srv.URL()},
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		MaxAttempts: 1,
	})
	return kms.New(clients), srv
}

func TestDecryptRoundTrip(t *testing.T) {
	c, srv := newClient(t)
	key := []byte("0123456789abcdef0123456789abcdef")
	blob, err := srv.Encrypt(keyID, key, accountContext)
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.Decrypt(context.Background(), keyID, blob, accountContext)
	if err != nil || string(got) != string(key) {
		t.Fatalf("Decrypt = %q, %v", got, err)
	}
	calls := srv.KMSCalls()
	if len(calls) != 1 || calls[0].Op != awstest.OpDecrypt || calls[0].KeyID != keyID || calls[0].EncryptionContext["cb:account"] != "acc_0123456789abcdef" || calls[0].EncryptionContext["cb:tenant"] != "ten_0123456789abcdef" {
		t.Fatalf("recorded calls: %+v", calls)
	}
	log := srv.Log()
	if len(log) != 1 || log[0].Service != "kms" || log[0].Region != "eu-west-1" {
		t.Fatalf("request log: %+v", log)
	}
}

func TestDecryptWithoutContext(t *testing.T) {
	c, srv := newClient(t)
	blob, _ := srv.Encrypt(keyID, []byte("p"), nil)
	if got, err := c.Decrypt(context.Background(), keyID, blob, nil); err != nil || string(got) != "p" {
		t.Fatalf("Decrypt = %q, %v", got, err)
	}
}

func TestDecryptRefusesWrongKeyAndContext(t *testing.T) {
	c, srv := newClient(t)
	blob, _ := srv.Encrypt(keyID, []byte("secret"), accountContext)
	cases := []struct {
		name string
		key  string
		ec   map[string]string
		code string
	}{
		{"wrong key", keyID + "x", accountContext, "IncorrectKeyException"},
		{"other account", keyID, map[string]string{"cb:tenant": "ten_0123456789abcdef", "cb:account": "acc_ffffffffffffffff"}, "InvalidCiphertextException"},
		{"no context", keyID, nil, "InvalidCiphertextException"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := c.Decrypt(context.Background(), tc.key, blob, tc.ec)
			if err == nil || got != nil || !transport.IsPermanent(err) {
				t.Fatalf("Decrypt = %q, %v; want a permanent error", got, err)
			}
			if !containsCode(err, tc.code) {
				t.Fatalf("error %v does not carry %s", err, tc.code)
			}
			if containsSecret(err, "secret") {
				t.Fatalf("error leaks plaintext: %v", err)
			}
		})
	}
	if _, err := c.Decrypt(context.Background(), keyID, []byte("garbage"), accountContext); !transport.IsPermanent(err) {
		t.Fatalf("garbage ciphertext = %v", err)
	}
}

func TestDecryptClassifiesFailures(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		code      string
		retryable bool
	}{
		{"internal", http.StatusInternalServerError, "KMSInternalException", true},
		{"dependency timeout", http.StatusInternalServerError, "DependencyTimeoutException", true},
		{"key unavailable", http.StatusInternalServerError, "KeyUnavailableException", true},
		{"throttled", http.StatusBadRequest, "ThrottlingException", true},
		{"unavailable", http.StatusServiceUnavailable, "ServiceUnavailable", true},
		{"disabled key", http.StatusBadRequest, "DisabledException", false},
		{"invalid state", http.StatusBadRequest, "KMSInvalidStateException", false},
		{"not found", http.StatusBadRequest, "NotFoundException", false},
		{"access denied", http.StatusBadRequest, "AccessDeniedException", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, srv := newClient(t)
			blob, _ := srv.Encrypt(keyID, []byte("p"), accountContext)
			srv.FailNextFor(awstest.OpDecrypt, 1, tc.status, tc.code)
			_, err := c.Decrypt(context.Background(), keyID, blob, accountContext)
			if err == nil || transport.IsRetryable(err) != tc.retryable || !containsCode(err, tc.code) {
				t.Fatalf("error = %v, want retryable=%v code=%s", err, tc.retryable, tc.code)
			}
			if got, err := c.Decrypt(context.Background(), keyID, blob, accountContext); err != nil || string(got) != "p" {
				t.Fatalf("decrypt after scripted failure = %q, %v", got, err)
			}
		})
	}
}

func TestDecryptValidatesBeforeCalling(t *testing.T) {
	c, srv := newClient(t)
	for name, call := range map[string]func() error{
		"no key":        func() error { _, err := c.Decrypt(context.Background(), "", []byte("x"), nil); return err },
		"no ciphertext": func() error { _, err := c.Decrypt(context.Background(), keyID, nil, nil); return err },
	} {
		if err := call(); !errors.Is(err, transport.ErrInvalid) || !transport.IsPermanent(err) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if srv.Requests() != 0 {
		t.Fatal("invalid input reached the endpoint")
	}
}

func TestDecryptHonoursContext(t *testing.T) {
	c, srv := newClient(t)
	blob, _ := srv.Encrypt(keyID, []byte("p"), nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Decrypt(ctx, keyID, blob, nil); !transport.IsRetryable(err) || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled decrypt = %v", err)
	}
	if srv.Requests() != 0 {
		t.Fatal("a cancelled call reached the endpoint")
	}
}

func TestDecryptWithoutRegionIsPermanent(t *testing.T) {
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	t.Setenv("AWS_CONFIG_FILE", t.TempDir()+"/none")
	_, err := kms.New(awsconf.New(awsconf.Config{})).Decrypt(context.Background(), keyID, []byte("x"), nil)
	if !transport.IsPermanent(err) {
		t.Fatalf("error = %v", err)
	}
}

func TestOneEndpointServesEventBridgeAndKMS(t *testing.T) {
	srv := awstest.New()
	defer srv.Close()
	t.Setenv("AWS_REGION", "eu-central-1")
	t.Setenv("AWS_ENDPOINT_URL", srv.URL())
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "")
	clients := awsconf.New(awsconf.Config{BusName: "gm-bus", MaxAttempts: 1})

	blob, _ := srv.Encrypt(keyID, []byte("account key"), accountContext)
	if got, err := kms.New(clients).Decrypt(context.Background(), keyID, blob, accountContext); err != nil || string(got) != "account key" {
		t.Fatalf("Decrypt = %q, %v", got, err)
	}
	ev := transport.Event{Source: "commsbroker.runner", DetailType: "engine.state", Detail: []byte(`{"state":"ready"}`)}
	if err := bus.New(clients).Put(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	if srv.RequestsFor(awstest.OpDecrypt) != 1 || srv.RequestsFor(awstest.OpPutEvents) != 1 || len(srv.Entries()) != 1 {
		t.Fatalf("log: %+v", srv.Log())
	}
	log := srv.Log()
	if log[0].Service != "kms" || log[1].Service != "events" || log[0].Region != "eu-central-1" {
		t.Fatalf("credential scopes: %+v", log)
	}
}

func TestConcurrentDecrypts(t *testing.T) {
	c, srv := newClient(t)
	blob, _ := srv.Encrypt(keyID, []byte("p"), accountContext)
	errs := make(chan error, 16)
	for range 16 {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, err := c.Decrypt(ctx, keyID, blob, accountContext)
			errs <- err
		}()
	}
	for range 16 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}

func containsCode(err error, code string) bool {
	return err != nil && strings.Contains(err.Error(), code)
}

func containsSecret(err error, secret string) bool { return strings.Contains(err.Error(), secret) }
