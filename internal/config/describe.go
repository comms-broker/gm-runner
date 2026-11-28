package config

import (
	"fmt"
	"strings"
)

const (
	varTenantID     = "CB_TENANT_ID"
	varAccountID    = "CB_ACCOUNT_ID"
	varChannel      = "CB_CHANNEL"
	varEngine       = "CB_ENGINE"
	varNumber       = "CB_EXPECTED_NUMBER"
	varGRPCAddr     = "CB_GRPC_ADDR"
	varHealthAddr   = "CB_HEALTH_ADDR"
	varToken        = "CB_RUNNER_TOKEN"
	varDatabaseURL  = "CB_DATABASE_URL"
	varEventBus     = "CB_EVENT_BUS"
	varKMSKeyID     = "CB_KMS_KEY_ID"
	varFakeScript   = "CB_FAKE_SCRIPT"
	varRegion       = "AWS_REGION"
	varEndpointURL  = "AWS_ENDPOINT_URL"
	varOTLPEndpoint = "OTEL_EXPORTER_OTLP_ENDPOINT"
	varLogLevel     = "CB_LOG_LEVEL"
	varDrainTimeout = "CB_DRAIN_TIMEOUT"
	varMediaMax     = "CB_MEDIA_MAX_BYTES"
	varBudgetMinute = "CB_SEND_BUDGET_PER_MINUTE"
	varBudgetDay    = "CB_SEND_BUDGET_PER_DAY"
	varRestart      = "CB_RESTART_BUDGET"
)

type Variable struct {
	Name     string
	Meaning  string
	Default  string
	Required bool
}

var variables = []Variable{
	{Name: varTenantID, Required: true, Meaning: "tenant served by this process: ten_ followed by 16 lowercase hex digits"},
	{Name: varAccountID, Required: true, Meaning: "account served by this process: acc_ followed by 16 lowercase hex digits"},
	{Name: varChannel, Required: true, Meaning: "channel of the account, must be gm"},
	{Name: varEngine, Required: true, Meaning: "real (libgm) or fake (the scripted fake, no network)"},
	{Name: varNumber, Required: true, Meaning: "phone number of the account, E.164 digits without +, 7 to 15 digits not starting with 0; a phone with another number is refused"},
	{Name: varGRPCAddr, Default: ":7443", Meaning: "gRPC listen address as host:port"},
	{Name: varHealthAddr, Default: ":9090", Meaning: "HTTP listen address for /healthz, /metrics, /version and /source as host:port, different from the gRPC address"},
	{Name: varToken, Required: true, Meaning: "bearer token every gRPC caller must present: at least 32 printable ASCII characters without spaces; never logged or printed"},
	{Name: varDatabaseURL, Required: true, Meaning: "PostgreSQL URL (postgres:// or postgresql://) of a role that is a member of cb_runner, with user and database; its password is never logged or printed"},
	{Name: varEventBus, Required: true, Meaning: "EventBridge bus name or ARN"},
	{Name: varKMSKeyID, Required: true, Meaning: "KMS key id, key ARN or alias that wraps the account key"},
	{Name: varFakeScript, Default: "the built-in script", Meaning: "only with CB_ENGINE=fake: a file path, or inline JSON when the trimmed value starts with {"},
	{Name: varRegion, Required: true, Meaning: "AWS region of EventBridge and KMS"},
	{Name: varEndpointURL, Default: "the AWS endpoints", Meaning: "http(s) URL that replaces the AWS endpoints of EventBridge and KMS, without credentials"},
	{Name: varOTLPEndpoint, Default: "trace export off", Meaning: "http(s) URL of the OTLP trace collector, without credentials"},
	{Name: varLogLevel, Default: "info", Meaning: "log level: debug, info, warn or error"},
	{Name: varDrainTimeout, Default: "110s", Meaning: "time a SIGTERM drain may take, a positive Go duration of at most 120s"},
	{Name: varMediaMax, Default: "104857600", Meaning: "largest attachment in bytes FetchMedia serves (100 MiB)"},
	{Name: varBudgetMinute, Default: "0", Meaning: "sends per minute the runner allows, 1 to 100000; 0 is off; when only CB_SEND_BUDGET_PER_DAY is set the minute limit is the maximum"},
	{Name: varBudgetDay, Default: "0", Meaning: "sends per rolling 24 hours the runner allows, 1 to 100000; 0 is off; when only CB_SEND_BUDGET_PER_MINUTE is set the day limit is the maximum"},
	{Name: varRestart, Default: "0", Meaning: "1 starts in disconnected(restart_budget) after more than 5 starts in 10 minutes; 0 is off"},
}

func Describe() []Variable {
	out := make([]Variable, len(variables))
	copy(out, variables)
	return out
}

func Usage() string {
	var b strings.Builder
	for _, v := range variables {
		def := "default " + v.Default
		if v.Required {
			def = "required"
		}
		fmt.Fprintf(&b, "%s (%s)\n\t%s\n", v.Name, def, v.Meaning)
	}
	return b.String()
}
