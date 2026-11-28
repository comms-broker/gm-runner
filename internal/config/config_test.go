package config

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/comms-broker/gm-runner/internal/budget"
)

const (
	testToken   = "tok-0123456789abcdefghijklmnopqrstuvwxyz"
	testPass    = "hunter2-db-pass"
	testDBURL   = "postgres://runner:" + testPass + "@db.internal:5432/gm?sslmode=disable"
	testNumber  = "4915112345678"
	testTenant  = "ten_0123456789abcdef"
	testAccount = "acc_fedcba9876543210"
)

func validEnv() map[string]string {
	return map[string]string{
		"CB_TENANT_ID":       testTenant,
		"CB_ACCOUNT_ID":      testAccount,
		"CB_CHANNEL":         "gm",
		"CB_ENGINE":          "real",
		"CB_EXPECTED_NUMBER": testNumber,
		"CB_RUNNER_TOKEN":    testToken,
		"CB_DATABASE_URL":    testDBURL,
		"CB_EVENT_BUS":       "gm-runner-bus",
		"CB_KMS_KEY_ID":      "arn:aws:kms:eu-west-1:123456789012:key/1234abcd-12ab-34cd-56ef-1234567890ab",
		"AWS_REGION":         "eu-west-1",
	}
}

func lookupOf(env map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		v, ok := env[name]
		return v, ok
	}
}

func parse(t *testing.T, env map[string]string) Config {
	t.Helper()
	c, err := FromEnv(lookupOf(env))
	if err != nil {
		t.Fatalf("FromEnv: %v", err)
	}
	return c
}

func problemsOf(t *testing.T, env map[string]string) *Error {
	t.Helper()
	_, err := FromEnv(lookupOf(env))
	var ce *Error
	if !errors.As(err, &ce) {
		t.Fatalf("FromEnv error = %v, want *Error", err)
	}
	return ce
}

func with(overrides map[string]string) map[string]string {
	env := validEnv()
	maps.Copy(env, overrides)
	return env
}

func TestDefaults(t *testing.T) {
	c := parse(t, validEnv())
	limits, enabled := c.SendBudget()
	script, inline := c.FakeScript()
	switch {
	case c.TenantID() != testTenant || c.AccountID() != testAccount || c.Channel() != "gm" || c.Engine() != EngineReal || c.ExpectedNumber() != testNumber:
		t.Fatalf("identity fields: %v", c)
	case c.GRPCAddr() != ":7443" || c.HealthAddr() != ":9090":
		t.Fatalf("addresses %q %q", c.GRPCAddr(), c.HealthAddr())
	case c.RunnerToken().Reveal() != testToken || c.DatabaseURL().Reveal() != testDBURL:
		t.Fatal("secrets not carried")
	case c.EventBus() != "gm-runner-bus" || c.AWSRegion() != "eu-west-1" || c.AWSEndpointURL() != "" || c.OTLPEndpoint() != "":
		t.Fatalf("aws fields: %v", c)
	case c.LogLevel().String() != "INFO" || c.DrainTimeout() != 110*time.Second || c.MediaMaxBytes() != 100<<20:
		t.Fatalf("limits: %v", c)
	case enabled || limits != (budget.Limits{}) || c.RestartBudget() || script != "" || inline:
		t.Fatalf("optional features not off by default: %v", c)
	}
}

func TestEveryValueIsRead(t *testing.T) {
	env := with(map[string]string{
		"CB_ENGINE":                   "fake",
		"CB_FAKE_SCRIPT":              ` {"events":[]}`,
		"CB_GRPC_ADDR":                "127.0.0.1:8443",
		"CB_HEALTH_ADDR":              "[::1]:8080",
		"AWS_ENDPOINT_URL":            "http://localhost:4566",
		"OTEL_EXPORTER_OTLP_ENDPOINT": "https://otel.internal:4318",
		"CB_LOG_LEVEL":                "WARN",
		"CB_DRAIN_TIMEOUT":            "2m",
		"CB_MEDIA_MAX_BYTES":          "1048576",
		"CB_SEND_BUDGET_PER_MINUTE":   "30",
		"CB_SEND_BUDGET_PER_DAY":      "500",
		"CB_RESTART_BUDGET":           "1",
	})
	c := parse(t, env)
	limits, enabled := c.SendBudget()
	script, inline := c.FakeScript()
	switch {
	case c.Engine() != EngineFake || script != ` {"events":[]}` || !inline:
		t.Fatalf("engine/script: %v %q %v", c.Engine(), script, inline)
	case c.GRPCAddr() != "127.0.0.1:8443" || c.HealthAddr() != "[::1]:8080":
		t.Fatalf("addresses %q %q", c.GRPCAddr(), c.HealthAddr())
	case c.AWSEndpointURL() != "http://localhost:4566" || c.OTLPEndpoint() != "https://otel.internal:4318":
		t.Fatalf("endpoints %q %q", c.AWSEndpointURL(), c.OTLPEndpoint())
	case c.LogLevel().String() != "WARN" || c.DrainTimeout() != 120*time.Second || c.MediaMaxBytes() != 1<<20:
		t.Fatalf("limits: %v", c)
	case !enabled || limits.PerMinute != 30 || limits.PerDay != 500 || !c.RestartBudget():
		t.Fatalf("budget %+v %v restart %v", limits, enabled, c.RestartBudget())
	}
}

func TestRegionMayComeFromTheSDK(t *testing.T) {
	env := validEnv()
	delete(env, "AWS_REGION")
	if c := parse(t, env); c.AWSRegion() != "" {
		t.Fatalf("AWSRegion = %q without AWS_REGION", c.AWSRegion())
	}
	if c := parse(t, with(map[string]string{"AWS_REGION": ""})); c.AWSRegion() != "" {
		t.Fatalf("AWSRegion = %q with an empty AWS_REGION", c.AWSRegion())
	}
}

func TestFakeScriptForms(t *testing.T) {
	cases := []struct {
		name   string
		engine string
		script string
		inline bool
		ok     bool
	}{
		{"path", "fake", "/etc/gm/script.json", false, true},
		{"relative path", "fake", "script.json", false, true},
		{"inline", "fake", `{"a":1}`, true, true},
		{"inline after spaces", "fake", "\n  {\"a\":1}", true, true},
		{"broken inline", "fake", `{"a":`, false, false},
		{"array is a path", "fake", `[1]`, false, true},
		{"nul in path", "fake", "a\x00b", false, false},
		{"with real engine", "real", "script.json", false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := with(map[string]string{"CB_ENGINE": tc.engine, "CB_FAKE_SCRIPT": tc.script})
			c, err := FromEnv(lookupOf(env))
			if tc.ok != (err == nil) {
				t.Fatalf("error = %v, want ok=%v", err, tc.ok)
			}
			if err != nil {
				if got := (&Error{}); !errors.As(err, &got) || !slices.Equal(got.Variables(), []string{"CB_FAKE_SCRIPT"}) {
					t.Fatalf("error %v does not name only CB_FAKE_SCRIPT", err)
				}
				return
			}
			if script, inline := c.FakeScript(); script != tc.script || inline != tc.inline {
				t.Fatalf("FakeScript = %q, %v", script, inline)
			}
		})
	}
	if c := parse(t, with(map[string]string{"CB_ENGINE": "fake"})); c.Engine() != EngineFake {
		t.Fatal("fake engine without a script must be accepted")
	}
}

func TestInvalidValues(t *testing.T) {
	long := strings.Repeat("a", 31)
	cases := []struct {
		variable string
		bad      []string
	}{
		{"CB_TENANT_ID", []string{"ten_0123456789ABCDEF", "ten_0123456789abcde", "ten_0123456789abcdef0", testAccount, "0123456789abcdef", " ten_0123456789abcdef"}},
		{"CB_ACCOUNT_ID", []string{"acc_0123456789abcdeg", "acc_0123456789abcde", testTenant, "acc_0123456789abcdef\n"}},
		{"CB_CHANNEL", []string{"sms", "GM", "gm ", "whatsapp"}},
		{"CB_ENGINE", []string{"REAL", "mock", "libgm", "real,fake"}},
		{"CB_EXPECTED_NUMBER", []string{"+4915112345678", "0123456", "123456", "1234567890123456", "49 151 12345678", "4915112345678x"}},
		{"CB_GRPC_ADDR", []string{"7443", ":70000", ":-1", "host:", "myhost:abc", ":7443 ", "a b:80", ":+80"}},
		{"CB_HEALTH_ADDR", []string{"9090", ":65536", "[::1]", ":8o"}},
		{"CB_RUNNER_TOKEN", []string{long, "tok with spaces 0123456789abcdefghijklmnop", strings.Repeat("a", 31) + "\n", strings.Repeat("é", 20)}},
		{"CB_DATABASE_URL", []string{"mysql://u:p@h/db", "postgres://h/db", "postgres://u:p@/db", "postgres://u:p@h", "host=h user=u dbname=d", "postgres://u:p@h/db?%zz", "://", "postgres://u:p@h:notaport/db"}},
		{"CB_EVENT_BUS", []string{"bus name", "bus\n", strings.Repeat("b", 1601), "bus;rm"}},
		{"CB_KMS_KEY_ID", []string{"key id", "k\n", strings.Repeat("k", 2049)}},
		{"AWS_REGION", []string{"E", "eu west 1", "EU-WEST-1", "x"}},
		{"AWS_ENDPOINT_URL", []string{"localhost:4566", "ftp://h", "http://", "http://u:p@h", "://x"}},
		{"OTEL_EXPORTER_OTLP_ENDPOINT", []string{"collector:4318", "grpc://h", "https://u:p@h"}},
		{"CB_LOG_LEVEL", []string{"trace", "fatal", "infoo"}},
		{"CB_DRAIN_TIMEOUT", []string{"0s", "-1s", "120.001s", "2m1s", "110", "soon", "1h"}},
		{"CB_MEDIA_MAX_BYTES", []string{"0", "-1", "1.5", "+5", "1e6", "99999999999999999999", "100MiB"}},
		{"CB_SEND_BUDGET_PER_MINUTE", []string{"-1", "100001", "x", "+1", "1.0"}},
		{"CB_SEND_BUDGET_PER_DAY", []string{"-1", "100001", "x", "01x"}},
		{"CB_RESTART_BUDGET", []string{"2", "true", "yes", "01", "-1"}},
	}
	for _, tc := range cases {
		for _, bad := range tc.bad {
			t.Run(tc.variable+"="+bad, func(t *testing.T) {
				env := with(map[string]string{tc.variable: bad})
				ce := problemsOf(t, env)
				if !slices.Equal(ce.Variables(), []string{tc.variable}) {
					t.Fatalf("error %v names %v, want only %s", ce, ce.Variables(), tc.variable)
				}
				if len(bad) > 8 && strings.Contains(ce.Error(), bad) {
					t.Fatalf("error echoes the value: %v", ce)
				}
			})
		}
	}
}

func TestValidBoundaries(t *testing.T) {
	cases := []map[string]string{
		{"CB_TENANT_ID": "ten_0000000000000000"},
		{"CB_EXPECTED_NUMBER": "1234567"},
		{"CB_EXPECTED_NUMBER": "123456789012345"},
		{"CB_GRPC_ADDR": ":0"},
		{"CB_GRPC_ADDR": "localhost:65535"},
		{"CB_RUNNER_TOKEN": strings.Repeat("t", 32)},
		{"CB_DATABASE_URL": "postgresql://runner@/gm?host=/var/run/postgresql"},
		{"CB_DATABASE_URL": "postgres://runner:p%40ss@[::1]:5432/gm"},
		{"CB_EVENT_BUS": "arn:aws:events:eu-west-1:123456789012:event-bus/gm"},
		{"CB_KMS_KEY_ID": "alias/gm-runner"},
		{"AWS_REGION": "us-gov-west-1"},
		{"AWS_REGION": "local"},
		{"CB_DRAIN_TIMEOUT": "1ms"},
		{"CB_DRAIN_TIMEOUT": "120s"},
		{"CB_MEDIA_MAX_BYTES": "1"},
		{"CB_MEDIA_MAX_BYTES": "9223372036854775807"},
		{"CB_SEND_BUDGET_PER_MINUTE": "100000", "CB_SEND_BUDGET_PER_DAY": "100000"},
		{"CB_LOG_LEVEL": "Debug"},
		{"CB_RESTART_BUDGET": "0"},
	}
	for _, env := range cases {
		if _, err := FromEnv(lookupOf(with(env))); err != nil {
			t.Errorf("%v: %v", env, err)
		}
	}
}

func TestEmptyCountsAsUnset(t *testing.T) {
	env := with(map[string]string{"CB_GRPC_ADDR": "", "CB_LOG_LEVEL": "", "CB_DRAIN_TIMEOUT": "", "AWS_ENDPOINT_URL": "", "CB_FAKE_SCRIPT": ""})
	c := parse(t, env)
	if c.GRPCAddr() != ":7443" || c.DrainTimeout() != 110*time.Second {
		t.Fatalf("empty values did not fall back to defaults: %v", c)
	}
	env["CB_TENANT_ID"] = ""
	if ce := problemsOf(t, env); !slices.Equal(ce.Variables(), []string{"CB_TENANT_ID"}) || !strings.Contains(ce.Error(), "is required") {
		t.Fatalf("empty required value: %v", ce)
	}
}

func TestMissingRequiredVariables(t *testing.T) {
	var required []string
	for _, v := range Describe() {
		if v.Required {
			required = append(required, v.Name)
		}
	}
	want := []string{"CB_TENANT_ID", "CB_ACCOUNT_ID", "CB_CHANNEL", "CB_ENGINE", "CB_EXPECTED_NUMBER", "CB_RUNNER_TOKEN", "CB_DATABASE_URL", "CB_EVENT_BUS", "CB_KMS_KEY_ID"}
	if !slices.Equal(required, want) {
		t.Fatalf("required variables: %v, want %v", required, want)
	}
	for _, name := range required {
		env := validEnv()
		delete(env, name)
		if ce := problemsOf(t, env); !slices.Equal(ce.Variables(), []string{name}) {
			t.Errorf("without %s: %v", name, ce)
		}
	}
	ce := problemsOf(t, map[string]string{})
	if !slices.Equal(ce.Variables(), required) {
		t.Fatalf("empty environment names %v, want %v", ce.Variables(), required)
	}
	_, err := FromEnv(nil)
	if !errors.As(err, new(*Error)) {
		t.Fatalf("nil lookup = %v", err)
	}
}

func TestOneErrorNamesEveryInvalidVariableWithoutSecrets(t *testing.T) {
	secretToken := "short-" + testPass
	env := with(map[string]string{
		"CB_TENANT_ID":              "bad-tenant",
		"CB_CHANNEL":                "sms",
		"CB_RUNNER_TOKEN":           secretToken,
		"CB_DATABASE_URL":           "mysql://runner:" + testPass + "@db/gm",
		"CB_EXPECTED_NUMBER":        "+" + testNumber,
		"CB_DRAIN_TIMEOUT":          "forever",
		"CB_SEND_BUDGET_PER_MINUTE": "-3",
		"CB_FAKE_SCRIPT":            `{"secret":"` + testPass,
		"CB_ENGINE":                 "fake",
	})
	_, err := FromEnv(lookupOf(env))
	var ce *Error
	if !errors.As(err, &ce) {
		t.Fatal(err)
	}
	want := []string{"CB_TENANT_ID", "CB_CHANNEL", "CB_EXPECTED_NUMBER", "CB_RUNNER_TOKEN", "CB_DATABASE_URL", "CB_FAKE_SCRIPT", "CB_DRAIN_TIMEOUT", "CB_SEND_BUDGET_PER_MINUTE"}
	if !slices.Equal(ce.Variables(), want) {
		t.Fatalf("variables = %v, want %v", ce.Variables(), want)
	}
	for _, name := range want {
		if !strings.Contains(ce.Error(), name) {
			t.Errorf("error does not mention %s: %v", name, ce)
		}
	}
	for _, leaked := range []string{testPass, secretToken, testNumber, "bad-tenant", "forever"} {
		if strings.Contains(ce.Error(), leaked) {
			t.Errorf("error leaks %q: %v", leaked, ce)
		}
	}
}

func TestAddressesMustDiffer(t *testing.T) {
	if ce := problemsOf(t, with(map[string]string{"CB_GRPC_ADDR": ":9090"})); !slices.Equal(ce.Variables(), []string{"CB_HEALTH_ADDR"}) {
		t.Fatalf("same default port: %v", ce)
	}
	if ce := problemsOf(t, with(map[string]string{"CB_GRPC_ADDR": ":8000", "CB_HEALTH_ADDR": ":8000"})); !slices.Equal(ce.Variables(), []string{"CB_HEALTH_ADDR"}) {
		t.Fatalf("same port: %v", ce)
	}
	parse(t, with(map[string]string{"CB_GRPC_ADDR": ":0", "CB_HEALTH_ADDR": ":0"}))
}

func TestSendBudget(t *testing.T) {
	cases := []struct {
		name    string
		perMin  string
		perDay  string
		enabled bool
		limits  budget.Limits
	}{
		{"off", "", "", false, budget.Limits{}},
		{"explicit zero", "0", "0", false, budget.Limits{}},
		{"both", "20", "300", true, budget.Limits{PerMinute: 20, PerDay: 300}},
		{"minute only turns the day limit off", "20", "", true, budget.Limits{PerMinute: 20, NoDayLimit: true}},
		{"day only turns the minute limit off", "0", "300", true, budget.Limits{NoMinuteLimit: true, PerDay: 300}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := parse(t, with(map[string]string{"CB_SEND_BUDGET_PER_MINUTE": tc.perMin, "CB_SEND_BUDGET_PER_DAY": tc.perDay}))
			limits, enabled := c.SendBudget()
			if enabled != tc.enabled || limits != tc.limits {
				t.Fatalf("SendBudget = %+v, %v", limits, enabled)
			}
			if enabled {
				if _, err := budget.New(limits); err != nil {
					t.Fatalf("limits rejected by budget: %v", err)
				}
			}
		})
	}
}

func TestConfigIsImmutable(t *testing.T) {
	env := validEnv()
	c := parse(t, env)
	env["CB_TENANT_ID"] = "changed"
	env["CB_RUNNER_TOKEN"] = "changed"
	if c.TenantID() != testTenant || c.RunnerToken().Reveal() != testToken {
		t.Fatal("Config follows the environment after parsing")
	}
	copyOf := c
	if copyOf.RunnerToken().Reveal() != testToken || copyOf.DatabaseURL().Reveal() != testDBURL {
		t.Fatal("copy lost secrets")
	}
	if (Config{}).RunnerToken().Reveal() != "" || (Config{}).DatabaseURL().Reveal() != "" || (Config{}).DatabaseURL().String() != "" {
		t.Fatal("zero Config carries secrets")
	}
}
