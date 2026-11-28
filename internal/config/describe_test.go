package config

import (
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type recorder struct {
	mu    sync.Mutex
	inner map[string]string
	reads map[string]bool
}

func newRecorder(env map[string]string) *recorder {
	return &recorder{inner: env, reads: map[string]bool{}}
}

func (r *recorder) lookup(name string) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reads[name] = true
	v, ok := r.inner[name]
	return v, ok
}

func (r *recorder) names() []string {
	var out []string
	for n := range r.reads {
		out = append(out, n)
	}
	slices.Sort(out)
	return out
}

func TestEveryVariableReadIsDescribed(t *testing.T) {
	var described []string
	for _, v := range Describe() {
		described = append(described, v.Name)
	}
	slices.Sort(described)
	for name, env := range map[string]map[string]string{
		"valid":   validEnv(),
		"empty":   {},
		"fake":    with(map[string]string{"CB_ENGINE": "fake", "CB_FAKE_SCRIPT": "{}"}),
		"invalid": with(map[string]string{"CB_ENGINE": "x", "CB_CHANNEL": "x", "CB_RUNNER_TOKEN": "x", "CB_DATABASE_URL": "x"}),
	} {
		rec := newRecorder(env)
		_, _ = FromEnv(rec.lookup)
		if got := rec.names(); !slices.Equal(got, described) {
			t.Errorf("%s environment: variables read %v, described %v", name, got, described)
		}
	}
}

func TestDescribeIsCompleteAndSelfConsistent(t *testing.T) {
	vars := Describe()
	seen := map[string]bool{}
	for _, v := range vars {
		if v.Name == "" || v.Meaning == "" || seen[v.Name] {
			t.Fatalf("incomplete or duplicate entry %+v", v)
		}
		seen[v.Name] = true
		if v.Required == (v.Default != "") {
			t.Fatalf("%s must be either required or carry a default: %+v", v.Name, v)
		}
		if !strings.HasPrefix(v.Name, "CB_") && !strings.HasPrefix(v.Name, "AWS_") && !strings.HasPrefix(v.Name, "OTEL_") {
			t.Fatalf("unexpected variable %s", v.Name)
		}
	}
	vars[0].Name = "mutated"
	if Describe()[0].Name == "mutated" {
		t.Fatal("Describe exposes the internal table")
	}
}

func TestDescribedDefaultsAreTheParsedDefaults(t *testing.T) {
	c := parse(t, validEnv())
	limits, enabled := c.SendBudget()
	drain, err := time.ParseDuration(defaultOf(t, "CB_DRAIN_TIMEOUT"))
	if err != nil || drain != c.DrainTimeout() {
		t.Fatalf("CB_DRAIN_TIMEOUT documents %v, parsed default is %v", drain, c.DrainTimeout())
	}
	checks := map[string]string{
		"CB_GRPC_ADDR":              c.GRPCAddr(),
		"CB_HEALTH_ADDR":            c.HealthAddr(),
		"CB_LOG_LEVEL":              strings.ToLower(c.LogLevel().String()),
		"CB_MEDIA_MAX_BYTES":        strconv.FormatInt(c.MediaMaxBytes(), 10),
		"CB_SEND_BUDGET_PER_MINUTE": strconv.Itoa(limits.PerMinute),
		"CB_SEND_BUDGET_PER_DAY":    strconv.Itoa(limits.PerDay),
		"CB_RESTART_BUDGET":         map[bool]string{false: "0", true: "1"}[c.RestartBudget()],
	}
	if enabled {
		t.Fatal("budget enabled by default")
	}
	for name, got := range checks {
		if want := defaultOf(t, name); want != got {
			t.Errorf("%s documents default %q, parsed default is %q", name, want, got)
		}
	}
}

func defaultOf(t *testing.T, name string) string {
	t.Helper()
	for _, v := range Describe() {
		if v.Name == name {
			return v.Default
		}
	}
	t.Fatalf("%s is not described", name)
	return ""
}

func TestOptionalVariablesNeverRequired(t *testing.T) {
	for _, v := range Describe() {
		if v.Required {
			continue
		}
		env := validEnv()
		delete(env, v.Name)
		if _, err := FromEnv(lookupOf(env)); err != nil {
			t.Errorf("optional %s is required: %v", v.Name, err)
		}
	}
}

func TestUsageListsEveryVariable(t *testing.T) {
	u := Usage()
	for _, v := range Describe() {
		if !strings.Contains(u, v.Name) || !strings.Contains(u, v.Meaning) {
			t.Errorf("Usage lacks %s", v.Name)
		}
	}
	if !strings.Contains(u, "CB_GRPC_ADDR (default :7443)") || !strings.Contains(u, "CB_RUNNER_TOKEN (required)") {
		t.Fatalf("Usage format: %s", u)
	}
}
