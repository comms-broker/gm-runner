// Package config parses and validates the process environment into an immutable Config that never prints its secrets.
package config

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/comms-broker/gm-runner/internal/budget"
)

type Engine string

const (
	EngineReal Engine = "real"
	EngineFake Engine = "fake"
)

const (
	ChannelGM            = "gm"
	MinTokenLength       = 32
	MaxDrainTimeout      = 120 * time.Second
	DefaultDrainTimeout  = 110 * time.Second
	DefaultMediaMaxBytes = int64(100 << 20)
	DefaultGRPCAddr      = ":7443"
	DefaultHealthAddr    = ":9090"
	DefaultLogLevel      = "info"
)

var (
	tenantRe  = regexp.MustCompile(`^ten_[0-9a-f]{16}$`)
	accountRe = regexp.MustCompile(`^acc_[0-9a-f]{16}$`)
	numberRe  = regexp.MustCompile(`^[1-9][0-9]{6,14}$`)
	digitsRe  = regexp.MustCompile(`^[0-9]{1,19}$`)
	hostRe    = regexp.MustCompile(`^[A-Za-z0-9._:%-]*$`)
	busRe     = regexp.MustCompile(`^[A-Za-z0-9._:/-]+$`)
	keyRe     = regexp.MustCompile(`^[A-Za-z0-9:/_+=,.@-]+$`)
	regionRe  = regexp.MustCompile(`^[a-z][a-z0-9-]{1,30}[a-z0-9]$`)
)

type settings struct {
	tenantID         string
	accountID        string
	engine           Engine
	expectedNumber   string
	grpcAddr         string
	healthAddr       string
	runnerToken      Secret
	databaseURL      DatabaseURL
	eventBus         string
	kmsKeyID         string
	fakeScript       string
	fakeScriptInline bool
	awsRegion        string
	awsEndpointURL   string
	otlpEndpoint     string
	logLevel         string
	drainTimeout     time.Duration
	mediaMaxBytes    int64
	sendPerMinute    int
	sendPerDay       int
	restartBudget    bool
}

type Config struct {
	get func() *settings
}

var zeroSettings settings

func newConfig(s settings) Config {
	return Config{get: func() *settings { return &s }}
}

func (c Config) s() *settings {
	if c.get == nil {
		return &zeroSettings
	}
	return c.get()
}

func (c Config) TenantID() string            { return c.s().tenantID }
func (c Config) AccountID() string           { return c.s().accountID }
func (c Config) Channel() string             { return ChannelGM }
func (c Config) Engine() Engine              { return c.s().engine }
func (c Config) ExpectedNumber() string      { return c.s().expectedNumber }
func (c Config) GRPCAddr() string            { return c.s().grpcAddr }
func (c Config) HealthAddr() string          { return c.s().healthAddr }
func (c Config) RunnerToken() Secret         { return c.s().runnerToken }
func (c Config) DatabaseURL() DatabaseURL    { return c.s().databaseURL }
func (c Config) EventBus() string            { return c.s().eventBus }
func (c Config) KMSKeyID() string            { return c.s().kmsKeyID }
func (c Config) AWSRegion() string           { return c.s().awsRegion }
func (c Config) AWSEndpointURL() string      { return c.s().awsEndpointURL }
func (c Config) OTLPEndpoint() string        { return c.s().otlpEndpoint }
func (c Config) DrainTimeout() time.Duration { return c.s().drainTimeout }
func (c Config) MediaMaxBytes() int64        { return c.s().mediaMaxBytes }
func (c Config) RestartBudget() bool         { return c.s().restartBudget }

func (c Config) FakeScript() (script string, inline bool) {
	return c.s().fakeScript, c.s().fakeScriptInline
}

func (c Config) LogLevel() slog.Level {
	var l slog.Level
	_ = l.UnmarshalText([]byte(c.s().logLevel))
	return l
}

func (c Config) SendBudget() (limits budget.Limits, enabled bool) {
	if c.s().sendPerMinute == 0 && c.s().sendPerDay == 0 {
		return budget.Limits{}, false
	}
	return budget.Limits{
		PerMinute:     c.s().sendPerMinute,
		PerDay:        c.s().sendPerDay,
		NoMinuteLimit: c.s().sendPerMinute == 0,
		NoDayLimit:    c.s().sendPerDay == 0,
	}, true
}

type view struct {
	TenantID       string `json:"tenant_id"`
	AccountID      string `json:"account_id"`
	Channel        string `json:"channel"`
	Engine         string `json:"engine"`
	ExpectedNumber string `json:"expected_number"`
	GRPCAddr       string `json:"grpc_addr"`
	HealthAddr     string `json:"health_addr"`
	RunnerToken    string `json:"runner_token"`
	DatabaseURL    string `json:"database_url"`
	EventBus       string `json:"event_bus"`
	KMSKeyID       string `json:"kms_key_id"`
	FakeScript     string `json:"fake_script"`
	AWSRegion      string `json:"aws_region"`
	AWSEndpointURL string `json:"aws_endpoint_url"`
	OTLPEndpoint   string `json:"otlp_endpoint"`
	LogLevel       string `json:"log_level"`
	DrainTimeout   string `json:"drain_timeout"`
	MediaMaxBytes  int64  `json:"media_max_bytes"`
	SendPerMinute  int    `json:"send_budget_per_minute"`
	SendPerDay     int    `json:"send_budget_per_day"`
	RestartBudget  bool   `json:"restart_budget"`
}

func (c Config) view() view {
	script := ""
	switch {
	case c.s().fakeScriptInline:
		script = fmt.Sprintf("inline JSON (%d bytes)", len(c.s().fakeScript))
	case c.s().fakeScript != "":
		script = c.s().fakeScript
	}
	return view{
		TenantID:       c.s().tenantID,
		AccountID:      c.s().accountID,
		Channel:        ChannelGM,
		Engine:         string(c.s().engine),
		ExpectedNumber: redactNumber(c.s().expectedNumber),
		GRPCAddr:       c.s().grpcAddr,
		HealthAddr:     c.s().healthAddr,
		RunnerToken:    redacted,
		DatabaseURL:    c.s().databaseURL.String(),
		EventBus:       c.s().eventBus,
		KMSKeyID:       c.s().kmsKeyID,
		FakeScript:     script,
		AWSRegion:      c.s().awsRegion,
		AWSEndpointURL: c.s().awsEndpointURL,
		OTLPEndpoint:   c.s().otlpEndpoint,
		LogLevel:       c.s().logLevel,
		DrainTimeout:   c.s().drainTimeout.String(),
		MediaMaxBytes:  c.s().mediaMaxBytes,
		SendPerMinute:  c.s().sendPerMinute,
		SendPerDay:     c.s().sendPerDay,
		RestartBudget:  c.s().restartBudget,
	}
}

func redactNumber(n string) string {
	if n == "" {
		return ""
	}
	return redacted
}

func (c Config) String() string {
	b, _ := json.Marshal(c.view())
	return "config" + string(b)
}

func (c Config) GoString() string { return c.String() }

func (c Config) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, c.String()) }

func (c Config) MarshalJSON() ([]byte, error) { return json.Marshal(c.view()) }

func (c Config) MarshalText() ([]byte, error) { return []byte(c.String()), nil }

func (c Config) LogValue() slog.Value {
	v := c.view()
	return slog.GroupValue(
		slog.String("tenant_id", v.TenantID),
		slog.String("account_id", v.AccountID),
		slog.String("channel", v.Channel),
		slog.String("engine", v.Engine),
		slog.String("grpc_addr", v.GRPCAddr),
		slog.String("health_addr", v.HealthAddr),
		slog.String("database_url", v.DatabaseURL),
		slog.String("event_bus", v.EventBus),
		slog.String("kms_key_id", v.KMSKeyID),
		slog.String("fake_script", v.FakeScript),
		slog.String("aws_region", v.AWSRegion),
		slog.String("aws_endpoint_url", v.AWSEndpointURL),
		slog.String("otlp_endpoint", v.OTLPEndpoint),
		slog.String("log_level", v.LogLevel),
		slog.Duration("drain_timeout", c.s().drainTimeout),
		slog.Int64("media_max_bytes", v.MediaMaxBytes),
		slog.Int("send_budget_per_minute", v.SendPerMinute),
		slog.Int("send_budget_per_day", v.SendPerDay),
		slog.Bool("restart_budget", v.RestartBudget),
	)
}

type parser struct {
	lookup   func(string) (string, bool)
	problems []Problem
}

func (p *parser) value(name string) (string, bool) {
	v, ok := p.lookup(name)
	return v, ok && v != ""
}

func (p *parser) fail(name, format string, args ...any) {
	p.problems = append(p.problems, Problem{Variable: name, Reason: fmt.Sprintf(format, args...)})
}

func (p *parser) required(name string) (string, bool) {
	v, ok := p.value(name)
	if !ok {
		p.fail(name, "is required")
	}
	return v, ok
}

func (p *parser) pattern(name string, re *regexp.Regexp, maxLen int, want string) string {
	v, ok := p.required(name)
	if !ok {
		return ""
	}
	return p.matching(name, v, re, maxLen, want)
}

func (p *parser) optionalPattern(name string, re *regexp.Regexp, maxLen int, want string) string {
	v, ok := p.value(name)
	if !ok {
		return ""
	}
	return p.matching(name, v, re, maxLen, want)
}

func (p *parser) matching(name, v string, re *regexp.Regexp, maxLen int, want string) string {
	if !re.MatchString(v) || len(v) > maxLen {
		p.fail(name, "must be %s", want)
		return ""
	}
	return v
}

func (p *parser) addr(name, def string) string {
	v, ok := p.value(name)
	if !ok {
		return def
	}
	host, port, err := net.SplitHostPort(v)
	if err != nil || !digitsRe.MatchString(port) || !hostRe.MatchString(host) {
		p.fail(name, "must be host:port with a port from 0 to 65535")
		return def
	}
	if n, _ := strconv.ParseUint(port, 10, 64); n > math.MaxUint16 {
		p.fail(name, "must be host:port with a port from 0 to 65535")
		return def
	}
	return v
}

func (p *parser) endpoint(name string) string {
	v, ok := p.value(name)
	if !ok {
		return ""
	}
	u, err := url.Parse(v)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		p.fail(name, "must be an http or https URL with a host and without credentials")
		return ""
	}
	return v
}

func (p *parser) count(name string, def, lo, hi int64) int64 {
	v, ok := p.value(name)
	if !ok {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || !digitsRe.MatchString(v) || n < lo || n > hi {
		p.fail(name, "must be a decimal integer from %d to %d", lo, hi)
		return def
	}
	return n
}

func (p *parser) databaseURL() DatabaseURL {
	v, ok := p.required(varDatabaseURL)
	if !ok {
		return DatabaseURL{}
	}
	const want = "must be a postgres:// or postgresql:// URL with a host, a user and a database"
	u, err := url.Parse(v)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		p.fail(varDatabaseURL, want)
		return DatabaseURL{}
	}
	q, qerr := url.ParseQuery(u.RawQuery)
	hasHost := u.Hostname() != "" || q.Get("host") != ""
	if qerr != nil || !hasHost || u.User.Username() == "" || strings.Trim(u.Path, "/") == "" {
		p.fail(varDatabaseURL, want)
		return DatabaseURL{}
	}
	return newDatabaseURL(u)
}

func (p *parser) token() Secret {
	v, ok := p.required(varToken)
	if !ok {
		return Secret{}
	}
	if len(v) < MinTokenLength {
		p.fail(varToken, "must be at least %d characters", MinTokenLength)
		return Secret{}
	}
	for i := 0; i < len(v); i++ {
		if v[i] < 0x21 || v[i] > 0x7e {
			p.fail(varToken, "must contain only printable ASCII characters without spaces")
			return Secret{}
		}
	}
	return newSecret(v)
}

func (p *parser) engine() Engine {
	v, ok := p.required(varEngine)
	if !ok {
		return ""
	}
	switch Engine(v) {
	case EngineReal, EngineFake:
		return Engine(v)
	}
	p.fail(varEngine, "must be real or fake")
	return ""
}

func (p *parser) fakeScript(engine Engine) (script string, inline bool) {
	v, ok := p.value(varFakeScript)
	if !ok {
		return "", false
	}
	if engine == EngineReal {
		p.fail(varFakeScript, "is only valid with %s=%s", varEngine, EngineFake)
		return "", false
	}
	if strings.ContainsRune(v, 0) {
		p.fail(varFakeScript, "must be a file path or inline JSON")
		return "", false
	}
	if strings.HasPrefix(strings.TrimSpace(v), "{") {
		var obj map[string]json.RawMessage
		if json.Unmarshal([]byte(v), &obj) != nil {
			p.fail(varFakeScript, "starts with { but is not a valid JSON object")
			return "", false
		}
		return v, true
	}
	return v, false
}

func (p *parser) logLevel() string {
	v, ok := p.value(varLogLevel)
	if !ok {
		return DefaultLogLevel
	}
	switch strings.ToLower(v) {
	case "debug", "info", "warn", "error":
		return strings.ToLower(v)
	}
	p.fail(varLogLevel, "must be debug, info, warn or error")
	return DefaultLogLevel
}

func (p *parser) drainTimeout() time.Duration {
	v, ok := p.value(varDrainTimeout)
	if !ok {
		return DefaultDrainTimeout
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 || d > MaxDrainTimeout {
		p.fail(varDrainTimeout, "must be a Go duration greater than 0 and at most %s", MaxDrainTimeout)
		return DefaultDrainTimeout
	}
	return d
}

func (p *parser) restartBudget() bool {
	v, ok := p.value(varRestart)
	if !ok {
		return false
	}
	switch v {
	case "0":
		return false
	case "1":
		return true
	}
	p.fail(varRestart, "must be 0 or 1")
	return false
}

func FromEnv(lookup func(string) (string, bool)) (Config, error) {
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}
	p := &parser{lookup: lookup}
	var c settings
	c.tenantID = p.pattern(varTenantID, tenantRe, 20, "ten_ followed by 16 lowercase hex digits")
	c.accountID = p.pattern(varAccountID, accountRe, 20, "acc_ followed by 16 lowercase hex digits")
	if v, ok := p.required(varChannel); ok && v != ChannelGM {
		p.fail(varChannel, "must be %s", ChannelGM)
	}
	c.engine = p.engine()
	c.expectedNumber = p.pattern(varNumber, numberRe, 15, "7 to 15 digits without a leading 0 and without +")
	c.grpcAddr = p.addr(varGRPCAddr, DefaultGRPCAddr)
	c.healthAddr = p.addr(varHealthAddr, DefaultHealthAddr)
	if c.grpcAddr == c.healthAddr && !strings.HasSuffix(c.grpcAddr, ":0") {
		p.fail(varHealthAddr, "must differ from %s", varGRPCAddr)
	}
	c.runnerToken = p.token()
	c.databaseURL = p.databaseURL()
	c.eventBus = p.pattern(varEventBus, busRe, 1600, "an EventBridge bus name or ARN")
	c.kmsKeyID = p.pattern(varKMSKeyID, keyRe, 2048, "a KMS key id, key ARN or alias")
	c.fakeScript, c.fakeScriptInline = p.fakeScript(c.engine)
	c.awsRegion = p.optionalPattern(varRegion, regionRe, 32, "an AWS region name such as eu-west-1")
	c.awsEndpointURL = p.endpoint(varEndpointURL)
	c.otlpEndpoint = p.endpoint(varOTLPEndpoint)
	c.logLevel = p.logLevel()
	c.drainTimeout = p.drainTimeout()
	c.mediaMaxBytes = p.count(varMediaMax, DefaultMediaMaxBytes, 1, math.MaxInt64)
	c.sendPerMinute = int(p.count(varBudgetMinute, 0, 0, budget.MaxPerMinute))
	c.sendPerDay = int(p.count(varBudgetDay, 0, 0, budget.MaxPerDay))
	c.restartBudget = p.restartBudget()
	if len(p.problems) > 0 {
		return Config{}, &Error{Problems: p.problems}
	}
	return newConfig(c), nil
}
