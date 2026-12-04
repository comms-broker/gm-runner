# What gm-runner talks to

gm-runner holds one Google Messages session for one account of a comms.broker cell. It has four outside interfaces: a gRPC service, three PostgreSQL tables, an EventBridge bus and a KMS key. The message definitions are in `proto/` (Apache-2.0, copied from the comms.broker repository by `hack/sync-proto.sh`). This page describes what the program does at each interface.

## Process

One process serves one account and keeps no files. Configuration is the environment:

| Variable | Meaning |
| --- | --- |
| `CB_TENANT_ID`, `CB_ACCOUNT_ID` | The account served: `ten_` or `acc_` followed by 16 lowercase hex digits |
| `CB_CHANNEL` | Must be `gm` |
| `CB_ENGINE` | `real` (libgm) or `fake` (the scripted fake, no network) |
| `CB_EXPECTED_NUMBER` | The account's phone number, E.164 digits without `+`. A phone with another number is refused |
| `CB_GRPC_ADDR` | gRPC listen address, default `:7443` |
| `CB_HEALTH_ADDR` | HTTP listen address for `/healthz`, `/metrics`, `/version`, `/source`, default `:9090` |
| `CB_RUNNER_TOKEN` | Bearer token every gRPC caller must present |
| `CB_DATABASE_URL` | PostgreSQL URL of a login that belongs to this account alone (a member of `cb_runner`); row-level security binds it to the account. It may open at most 4 connections |
| `CB_EVENT_BUS` | EventBridge bus name |
| `CB_KMS_KEY_ID` | KMS key that wraps the account key |
| `CB_FAKE_SCRIPT` | With `CB_ENGINE=fake`: a path, or inline JSON when the value starts with `{` |
| `AWS_REGION`, `AWS_ENDPOINT_URL` | Standard AWS SDK settings |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Optional trace export |
| `CB_LOG_LEVEL` | `debug`, `info` (default), `warn`, `error` |
| `CB_DRAIN_TIMEOUT` | Time a `SIGTERM` drain may take, default `110s`, at most `120s` |
| `CB_MEDIA_MAX_BYTES` | Largest attachment `FetchMedia` serves, default 100 MiB |
| `CB_SEND_BUDGET_PER_MINUTE`, `CB_SEND_BUDGET_PER_DAY` | Optional send budget inside the runner; `0` (default) is off |
| `CB_RESTART_BUDGET` | `1`: start in `disconnected(restart_budget)` after more than 5 starts in 10 minutes; `0` (default) is off |

- Without a stored session the runner stays `unpaired` and opens no connection. With one, it checks the phone's number and connects on its own.
- `SIGTERM` drains: stop taking events, finish the inbox write in flight, save the session, release the lease, close the session, exit within the drain timeout.
- One instance writes for an account at a time. At start the runner picks a random instance id (32 hex digits) and calls `SELECT cb_runner_lease($1)` before it opens the session; SQLSTATE `55P03` means another instance holds a lease renewed in the last 30 seconds, and the runner then opens nothing and tries again every 10 seconds. It renews with the same call every 10 seconds. When a renewal is refused, or none has succeeded for 30 seconds, it closes the session before any further write and exits non-zero. After a clean drain it calls `SELECT cb_runner_release($1)`.
- The runner never marks messages read, never sends typing notifications or reactions, never deletes or changes conversations and never uploads media. Architecture tests enforce it.

## gRPC

`commsbroker.runner.v1.RunnerService` and `grpc.health.v1.Health`, plain gRPC. Every `RunnerService` call must carry the metadata `authorization: Bearer <CB_RUNNER_TOKEN>`; anything else is `UNAUTHENTICATED`. The comparison takes constant time.

- `Pair` with `PAIR_METHOD_QR` streams QR payloads (each replaces the last), then `succeeded` or `rejected`. With `PAIR_METHOD_GOOGLE_ACCOUNT` the request carries the user's Google cookies and the stream carries the emoji to confirm on the phone. `PAIR_METHOD_CODE` is rejected as `UNSUPPORTED_METHOD`. A cancelled stream cancels the pairing. A runner with a stored session ends the stream at once with `ALREADY_PAIRED`; a second `Pair` while one runs ends with `IN_PROGRESS` and does not disturb the first. `expected_number` in the request must equal the account's. QR payloads, emoji and cookies go to the caller or the sealed session only.
- `Send` sends one text message at a time; a concurrent call answers `SEND_OUTCOME_BUSY`. The wire id is derived from `send_id`: `tmp_` followed by the first 12 characters of the decimal form of `SHA-256("commsbroker/send-id/v1" || 0x00 || send_id)` read as an unsigned big-endian integer (left-padded with zeros if shorter). `proto/testdata/seal_vectors.json` holds test vectors.
- `RequestHistory` answers `UNSUPPORTED`: the archive is live-only from pairing.
- `Logout` deletes every device-store row of the account, unpairs at Google and ends in `unpaired`, after which `Pair` works again. An unpairing by the phone or by Google deletes the same rows and ends in `disconnected(logged_out)`; `Pair` works from there too.
- `FetchMedia` streams a header, chunks of at most 64 KiB and a trailer with the SHA-256 of the bytes. One fetch runs at a time. Failures are gRPC statuses: `NOT_FOUND` (gone for good), `UNAVAILABLE` (retry later), `FAILED_PRECONDITION` (not connected), `INVALID_ARGUMENT` (the descriptor is corrupted, which a check over its bytes detects, or does not match the request), `DATA_LOSS` (a hash check failed), `RESOURCE_EXHAUSTED` (over `max_bytes`, or another fetch is running).
- `Version` reports the build, `libgm` or `fake`, and `source_url`.

## Keys

`accounts.wrapped_key` is unwrapped with KMS `Decrypt` under `CB_KMS_KEY_ID` and the encryption context `{"cb:tenant": <tenant id>, "cb:account": <account id>}`, giving a 32-byte key. A NULL `wrapped_key` means the account is being deleted and the runner exits. Three subkeys are derived, `HKDF-SHA256(account key, salt empty, info "commsbroker/v1/" + label)`, 32 bytes each:

| Label | Use |
| --- | --- |
| `inbox-seal` | Sealing `inbox.payload` |
| `device-store` | Sealing `device_store.value` and hiding `device_store.key` |
| `log-redact` | HMAC-SHA256 of chat and message ids where a log line needs to tell them apart |

The 4-byte key id is the first 4 bytes of `HKDF-SHA256(account key, info "commsbroker/v1/key-id")`. A sealed value is `0x01 || key id || 12 random nonce bytes || AES-256-GCM ciphertext and tag`, with additional data `label || 0x00 || tenant id || 0x00 || account id`.

## SQL

Row-level security binds the login to its account. The runner still starts every transaction with `SELECT set_config('app.tenant_id', $1, true), set_config('app.account_id', $2, true)`, which older schemas need and newer ones ignore. It uses no `LISTEN`, `NOTIFY` or advisory locks. `proto/sql/runner_fixture.sql` builds this side of the schema in an empty PostgreSQL 16 for tests. The statements the runner issues:

- `SELECT id, tenant_id, channel, expected_number, wrapped_key, sandbox FROM accounts WHERE id = $1`
- `INSERT INTO inbox (tenant_id, account_id, payload) VALUES ($1, $2, $3)`: one row per event, on one connection, in the order received, before the event is acknowledged to Google. `payload` is the sealed binary `InboxEnvelope` with `v = 1`. On a transient error (SQLSTATE class `08`, `40001`, `40P01`, `57P01`, or `53400`, which means the backlog is at its cap of 5,000 rows) the same insert is retried with backoff from 250 ms to 5 s for up to 30 s while the event stays unacknowledged; after that the event is refused. A payload over 1 MiB is dropped and counted. Rows may repeat an event; the reader applies them idempotently. The runner never reads or deletes inbox rows.
- `SELECT inbox_backlog($1)` for the backlog gauge, `SELECT cb_runner_lease($1)` and `SELECT cb_runner_release($1)` for the lease.
- `SELECT`, `INSERT`, `UPDATE`, `DELETE` on `device_store (tenant_id, account_id, bucket, key, value, updated_at)`: `key` is `HMAC-SHA256(device-store subkey, bucket || 0x00 || name)`, `value` is sealed. Buckets: `session` (the libgm session), `direct_chats` (which conversation a contact was last seen under), `runner_state` (the fake engine's pairing, the optional budgets). `Logout` and an unpairing by the phone delete every row of the account.

### What goes in the inbox

Identifiers are canonical and carry the channel prefix: a chat is `gm:` + the conversation id, a participant is `gm:+<E.164 digits>` or, without a phone number, `gm:` + its lowercased address.

| Event | Envelope |
| --- | --- |
| Message, in or out | `Message` with `kind` `TEXT`, `MEDIA` or `OTHER`. A message with several attachments is written as one row per attachment: the first under the message id with the text, the rest as `<id>.<n>` |
| Edit | `Message` with `kind` `EDIT` and `target` |
| Deletion | `Message` with `kind` `REVOKE` and `target` |
| Group conversation | `Group` with subject and members |
| Contact name of a direct conversation | `ContactName` |
| The same contact seen under a new conversation id (RCS and SMS threads of one number) | `IdentityLink` from the old chat id to the new one, source `rcs_fallback` |

## Events

`engine.state` (on every change and once after start), `pairing.qr` (a payload was handed to the caller; the event never carries it), `pairing.succeeded` and `pairing.rejected` go to the EventBridge bus `CB_EVENT_BUS` with source `commsbroker.runner`, detail-type the event type and the JSON form of `commsbroker.events.v1.Event` as detail.

## HTTP

`GET /healthz`, `GET /metrics` (Prometheus text, names under `commsbroker_runner_`), `GET /version` (JSON form of `VersionResponse`) and `GET /source`, which redirects to this repository: the AGPL source offer.
