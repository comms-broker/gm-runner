# ADR 0005: Protocol calls the adapter makes and traffic libgm sends by itself

Status: accepted

## Calls the adapter makes (the archtest allow-list over `*libgm.Client`)

`SetEventHandler`, `FetchConfig` (before every connect and pairing, as the web client does),
`Connect`, `Disconnect`, `StartLogin` and `RefreshPhoneRelay` (QR pairing, refreshed every
30 s), `StartGaiaPairing` and `FinishGaiaPairing` (Google-account pairing), `Unpair`
(Google-account sessions) and `UnpairBugle` (QR sessions; libgm's `Unpair` sends the Gaia
unpair for them because `HasCookies` is true for non-Google sessions), `GetConversation`
(on a send to a conversation not seen yet, to get the outgoing participant and SIM, and
after a connection opens for each conversation whose metadata was refused earlier, see
ADR 0002; both run off the reader goroutine),
`SendMessage` (text only) and `DownloadMedia` (only on an explicit `FetchMedia`). The
adapter never marks read, types, reacts, deletes, edits conversations or settings, uploads,
creates conversations, lists conversations or messages, or fetches avatars, thumbnails or
full-size images. Any new method call fails `internal/archtest` until it is reviewed.

## Traffic libgm sends on its own and that cannot be turned off

- `AckMessages` for every received payload, every 5 s and 2 s after connect (gated, see
  ADR 0002).
- `RegisterRefresh` to renew the tachyon token when it is within an hour of expiry.
- After each connect: `GET_UPDATES` (`SetActiveSession`, which makes this browser the active
  session and deactivates other web sessions) and `IS_BUGLE_DEFAULT`.
- `NOTIFY_DITTO_ACTIVITY` pings to the phone every minute, recovery pings, a repeated
  `SetActiveSession` and a listener re-open while the phone is silent (ADR 0001), and an
  extra `GET_UPDATES` after a gap or when no data arrived for ~3 hours.
- `ACK_BROWSER_PRESENCE` in reply to presence checks.
- `RevokeRelayPairing`/`UNPAIR_GAIA_PAIRING` and `CANCEL_GAIA_PAIRING` only when pairing or
  logging out.

`HackySetActiveMayFail` (the connector's retry of `SetActiveSession`) is not acted on; the
supervisor's reconnect covers a session that never becomes active only if the connection
drops. Push registration (`RegisterPush`, which calls `UpdateSettings`) is not used, so no
push keys are stored.
