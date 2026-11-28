# ADR 0001: The supervisor owns reconnection; libgm owns phone liveness

Status: accepted

## Context

libgm has two retry mechanisms of its own:

- `doLongPoll` loops forever on a failed long-poll request or token refresh, emitting
  `ListenTemporaryError` and sleeping `(errorCount+1)*5` seconds, with no cap and no jitter.
- The ditto pinger pings the phone every minute. After missed pings it re-arms the
  event subscription (`SetActiveSession`) and, after three, calls `Client.Reconnect`,
  which closes and reopens the long poll on the same client, rate limited by its own
  backoff of 1 minute doubling to 64 minutes.

The runner needs one policy: 2 s doubling to 5 minutes, jitter in [d/2, d], reset after a
connection that stayed up a minute, and permanent stops that wait for an operator.

## Decision

- The engine supervisor owns reconnection after any drop of the connection to Google. The
  adapter reports the first `ListenTemporaryError` (and `BROWSER_INACTIVE_FROM_TIMEOUT` /
  `_FROM_INACTIVITY`) as `Disconnected`; the supervisor disconnects that libgm client and
  later dials a fresh one. libgm's internal retry loop therefore never gets to run: it is
  sleeping when `Disconnect` bumps its listen id, and it exits on wake-up.
- Every dial uses a new `libgm.Client`, so no ack queue, dedup ring or `listenID` survives
  from a connection the supervisor has given up on.
- libgm keeps the phone-liveness ladder (pings, `SetActiveSession`, listener re-open). It
  runs while the connection to Google is healthy and only the phone is silent; the
  supervisor is in `disconnected(phone_unreachable)` then and does not redial, so the two
  never act on the same failure. The ladder's re-open emits no disconnect event, only
  another `ListenRecovered`, which the adapter ignores after the first.
- A long poll ending normally (the server closes each stream after a while) is not a
  drop: libgm reopens it without an error event and the adapter reports nothing.
- `ListenFatalError`, a revoked pairing and `GaiaLoggedOut` are permanent; the supervisor
  never retries them.

## Consequences

- Drops are reported promptly and uniformly, at the cost of one extra TCP/TLS handshake
  per drop compared with letting libgm retry on the same client.
- A phone that is silent for more than ~3 minutes makes libgm reopen the long poll on its
  own; that traffic is libgm's and is not visible as a state change.
