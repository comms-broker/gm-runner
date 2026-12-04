# gm-runner

gm-runner is the Google Messages session runner of comms.broker. One process holds one Google Messages session for one account: it pairs the account, keeps the session connected, writes what arrives into the account's inbox and sends text messages on request. It is built on libgm from [mautrix-gmessages](https://github.com/mautrix/gmessages) and is licensed under AGPL-3.0-or-later.

gm-runner is not affiliated with or endorsed by Google. Pairing and messaging use the undocumented protocol of Google Messages for web. Google may change or block it at any time.

## Source

This repository is the complete source of the program. The running program serves the source offer of the AGPL: `GET /source` on the health address redirects to `https://github.com/comms-broker/gm-runner`, and `GET /version` and the `Version` RPC name it in `source_url`. `gm-runner -version` prints the version, the commit, the libgm version, the licence and the source URL.

## Build and test

You need Go (the version in `go.mod`), Docker for the integration tests, golangci-lint v2, and protoc with protoc-gen-go and protoc-gen-go-grpc for the generated code.

```sh
make build        # go build ./...
make test         # go test -race -count=1 ./...  (starts PostgreSQL 16 with testcontainers)
make lint         # golangci-lint run ./...
make check        # build, vet, test and lint
make proto-check  # fails when internal/gen is stale
make image        # builds comms-broker/gm-runner:<version> and :latest
make memory       # the memory proof, verbose
make conformance  # the shared conformance suite against the binary (needs Docker)
make conformance-image  # the same suite against the image make image builds
```

The image is built from the repository root. It is `gcr.io/distroless/static-debian13:nonroot`, runs as user 65532, exposes 7443 (gRPC) and 9090 (HTTP), carries `LICENSE` and `NOTICE` under `/licenses` and checks its health with `gm-runner healthcheck`, which asks `/healthz` on `CB_HEALTH_ADDR`.

## Environment

Configuration is the environment only. Variables the runner does not know are ignored. Secrets (the token, the database password) are never logged.

| Variable | Required | Default | Meaning |
| --- | --- | --- | --- |
| `CB_TENANT_ID` | yes |  | tenant served by this process: ten_ followed by 16 lowercase hex digits |
| `CB_ACCOUNT_ID` | yes |  | account served by this process: acc_ followed by 16 lowercase hex digits |
| `CB_CHANNEL` | yes |  | channel of the account, must be gm |
| `CB_ENGINE` | yes |  | real (libgm) or fake (the scripted fake, no network) |
| `CB_EXPECTED_NUMBER` | yes |  | phone number of the account, E.164 digits without +, 7 to 15 digits not starting with 0; a phone with another number is refused |
| `CB_GRPC_ADDR` | no | :7443 | gRPC listen address as host:port |
| `CB_HEALTH_ADDR` | no | :9090 | HTTP listen address for /healthz, /metrics, /version and /source as host:port, different from the gRPC address |
| `CB_RUNNER_TOKEN` | yes |  | bearer token every gRPC caller must present: at least 32 printable ASCII characters without spaces; never logged or printed |
| `CB_DATABASE_URL` | yes |  | PostgreSQL URL (postgres:// or postgresql://) of a role that is a member of cb_runner, with user and database; its password is never logged or printed |
| `CB_EVENT_BUS` | yes |  | EventBridge bus name or ARN |
| `CB_KMS_KEY_ID` | yes |  | KMS key id, key ARN or alias that wraps the account key |
| `CB_FAKE_SCRIPT` | no | the built-in script | only with CB_ENGINE=fake: a file path, or inline JSON when the trimmed value starts with { |
| `AWS_REGION` | no | the AWS SDK default (AWS_DEFAULT_REGION or the shared config profile) | AWS region of EventBridge and KMS |
| `AWS_ENDPOINT_URL` | no | the AWS endpoints | http(s) URL that replaces the AWS endpoints of EventBridge and KMS, without credentials |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | no | trace export off | http(s) URL of the OTLP trace collector, without credentials |
| `CB_LOG_LEVEL` | no | info | log level: debug, info, warn or error |
| `CB_DRAIN_TIMEOUT` | no | 110s | time a SIGTERM drain may take, a positive Go duration of at most 120s |
| `CB_MEDIA_MAX_BYTES` | no | 104857600 | largest attachment in bytes FetchMedia serves (100 MiB) |
| `CB_SEND_BUDGET_PER_MINUTE` | no | 0 | sends per minute the runner allows, 1 to 100000; 0 is off |
| `CB_SEND_BUDGET_PER_DAY` | no | 0 | sends per rolling 24 hours the runner allows, 1 to 100000; 0 is off |
| `CB_RESTART_BUDGET` | no | 0 | 1 starts in disconnected(restart_budget) after more than 5 starts in 10 minutes; 0 is off |

## The fake

With `CB_ENGINE=fake` the runner uses a scripted stand-in for Google Messages. It makes no network calls. `CB_FAKE_SCRIPT` is a file path or inline JSON; without it the built-in script (`internal/fake/default.json`) plays. The fake's session is stored like a real one, so a paired fake comes back paired after a restart. The session also holds the position in the script: every step that is played and taken moves it, and a restarted fake with the same steps resumes after the last step taken instead of playing the script again. A script with other steps starts from its first step.

The built-in script also delivers live texts from Alice Example in chat `1001` with the words `headlamp`, `lighthouse` and `glacier`, so an archive search has something to find. It sets `pong`: a sent text that starts with `ping` (case-sensitive) is answered about 300 ms later by an incoming `pong: <the sent text>` in the same chat. The reply is not part of the script position and is lost if the connection ends first.

A script has optional settings and a list of steps that play one by one, `interval_ms` apart (default 20), on each connection:

```json
{
  "pair": {"outcome": "success", "delay_ms": 500},
  "qr_refreshes": 2,
  "send": {"outcome": "sent", "delay_ms": 100},
  "steps": [
    {"conversation": {"id": "1001", "name": "Alice", "rcs": true, "participants": [{"address": "+15550100021", "name": "Alice"}]}},
    {"message": {"chat": "1001", "id": "m-1", "from": "+15550100021", "text": "Are we still on?"}},
    {"edit": {"chat": "1001", "id": "m-1", "text": "Are we still on for Saturday?"}},
    {"phone": "unreachable"},
    {"wait_ms": 1000},
    {"phone": "reachable"},
    {"revoke": {"chat": "1001", "id": "m-1"}}
  ]
}
```

Settings: `account` (the phone's number, E.164 with `+`; default `CB_EXPECTED_NUMBER`), `paired` (start paired without a stored session), `numbers_unknown`, `interval_ms`, `pair` (`outcome` `success` or `timeout`, `delay_ms`), `qr_refreshes`, `connect_failures`, `newer_version` (after a `stop: "outdated"` the fake refuses to connect as outdated unless this is set, which stands for a newer protocol version being available to the reconnect), `send` (`outcome` `sent`, `rejected` with a `code`, `unknown`, `recipient_unavailable` or `not_connected`; `delay_ms`), `pong` (answer a sent text that starts with `ping`; off unless set). Steps: `conversation`, `message` (with `from`, or `from_me`, `reply_to`, `send_id`, `ts` (RFC 3339; default the time it plays) and one `attachment` with `mime_type`, `name`, `data_base64` and `fetch`: empty for an intact download, `corrupt` (the download fails its integrity check halfway, `DATA_LOSS`), `gone` (`NOT_FOUND`) or `unavailable` (`UNAVAILABLE`)), `edit` and `revoke` (both with an optional `ts`), `redeliver` (`chat` and `id` of an earlier message, delivered again on purpose), `disconnect`, `stop` (`replaced`, `logged_out`, `connect_failure`, `outdated`), `phone` (`unreachable`, `reachable`) and `wait_ms`. A script with an `account` other than `CB_EXPECTED_NUMBER` tests the owner check.

## Pairing

Pairing is driven by the `Pair` RPC with a bearer token. A runner with a stored session answers `ALREADY_PAIRED`; a second `Pair` while one runs answers `IN_PROGRESS`.

- QR: `PAIR_METHOD_QR` streams QR payloads, each replacing the last, until the phone scans one; then `succeeded` or `rejected`.
- Google account: `PAIR_METHOD_GOOGLE_ACCOUNT` takes the user's Google cookies in the request and streams the emoji the user confirms on the phone.

An explicit `Logout` ends in `unpaired` and an unpairing by the phone or by Google in `disconnected(logged_out)`; `Pair` works again from both.

The phone's number must equal `CB_EXPECTED_NUMBER`. Another number ends the pairing with `OWNER_MISMATCH`, the session is unpaired at Google and every device-store row of the account is deleted. QR payloads, emoji and cookies go only to the caller and the sealed session; they never reach logs, events or metrics.

## What it writes

Everything the runner reads and writes outside the process is described in [`docs/contract.md`](docs/contract.md): the gRPC service, the `inbox` and `device_store` rows (sealed with keys derived from the account key that KMS unwraps), the lease, the EventBridge events and the HTTP endpoints. Message definitions are in `proto/`.

One instance writes for an account at a time. The runner takes a lease in the database before it opens the session, renews it every 10 seconds and exits without writing when the lease is lost. A second instance waits until the lease is free and holds no database connection between its attempts; a running instance uses at most 3 of the login's 4 connections, so the waiting instance's lease call never takes one the running instance needs. On `SIGTERM` it stops taking events, lets the write in flight finish, saves the session, releases the lease, closes the session and exits within `CB_DRAIN_TIMEOUT`. A second signal exits at once.

## Passivity

The runner never marks messages read, never sends typing notifications or reactions, never deletes or changes conversations and never uploads media. It downloads media only on an explicit `FetchMedia`. The architecture tests in `internal/archtest` allow only a reviewed list of libgm calls and keep libgm inside `internal/gm`.

libgm sends some traffic by itself that cannot be turned off: acknowledgements of received data, token refreshes, the active-session update after each connect, pings to the phone and replies to presence checks. [ADR 0005](docs/adr/0005-protocol-traffic.md) lists them.

## Metrics

`GET /metrics` serves Prometheus text. All names start with `commsbroker_runner_`:

| Metric | Meaning |
| --- | --- |
| `connected`, `paired` | 1 while connected or paired |
| `engine_state{state,reason}` | 1 for the current state and disconnect reason |
| `inbox_backlog` | inbox rows not yet taken by the reader, every 30 seconds |
| `ingest_refused_total{reason}` | events refused and left unacknowledged, each counted once under one cause: the inbox writer's (`backlog_full`, `store_error`), the lease fence's (`fenced`), or the engine's (`owner_check`, `stopping`, `sink` for a sink that panicked); also events dropped (`too_large`, `invalid`) |
| `ingest_dropped_total{reason}` | payloads the client dropped on purpose |
| `send_total{outcome}` | `Send` calls by outcome |
| `starts_total` | starts of the protocol session |
| `connect_attempts_total` | connection attempts to Google Messages, the first one and every retry; the state stays `connecting` between failed attempts |
| `pairings_total{result}` | pairings that ended, by result |
| `logout_failures_total` | failed attempts to unpair at Google |
| `events_total{type,result}` | bus events published or dropped |
| `panics_total{name}` | recovered panics |

## Memory

The process must idle under 128 MiB of resident memory. It sets a soft Go memory limit of 100 MiB unless `GOMEMLIMIT` is set, and every queue and buffer is bounded. `TestMemoryOfTheBinaryStaysUnder128MiB` in `internal/app` builds the binary, runs it with the fake against the test database, pairs it, lets the default script play, waits 10 seconds and fails when `VmRSS` or `VmHWM` reaches 128 MiB. Run it with `make memory`.

## Resyncing proto/

`proto/` is copied from the comms.broker repository and is not edited here. To take a new version:

```sh
hack/sync-proto.sh /path/to/comms.broker
make proto-check
```

The script replaces `proto/` and regenerates `internal/gen`.

## Conformance suite

`conformance/suite` and `conformance/awstest` are a mirror of the runner conformance suite that comms.broker keeps next to its WhatsApp runner (`runners/wa/conformance`). It is contract-level test code under Apache-2.0, the only code besides `proto/` that is copied from that repository, and it is not linked into the binary. The suite drives a runner from outside, through gRPC, PostgreSQL 16 (in a container, with the schema of `proto/sql/runner_fixture.sql`), a local stand-in for EventBridge, KMS and S3, its logs and its memory, and checks the contract every runner shares. `conformance/profile_gm_test.go` says what is particular to Google Messages: the channel, QR pairing with its refreshes and Google-account pairing with cookies, the capabilities (no history, phone unreachable, a reconnect after a refused event), edit ids that end in the inbox writer's per-process revision, and a fake script with the expected inbox rows for every scenario.

```sh
make conformance                 # builds the binary once, then runs every case
make conformance-image           # builds the image, then runs every case against it
CB_CONFORMANCE_BIN=bin/gm-runner make conformance   # an existing binary
```

`go test ./...`, and so `make check`, runs the suite too (binary mode, Docker required) next to `TestMirrorMatchesItsManifest`, which fails when a mirrored file differs from `conformance/MIRROR`; `make conformance` runs the suite alone. The mirror is not edited here. A change the suite needs for Google Messages goes to comms.broker first; then take the new version:

```sh
hack/sync-conformance.sh /path/to/comms.broker
go test ./conformance/
```

The script copies both directories, rewrites the import path `github.com/comms-broker/comms.broker/runners/wa/` to `github.com/comms-broker/gm-runner/` and nothing else, and writes `conformance/MIRROR` with the source commit and the SHA-256 of every file. It refuses to run over a mirror with local changes and from a source with uncommitted changes in those directories, and it never touches the profile.
