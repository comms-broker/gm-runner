# ADR 0003: Learning the account's own number

Status: accepted

## Context

The account record carries one expected E.164 number. Neither pairing flow tells the
browser which number the phone has: QR pairing yields `PairedData` with device ids only,
and Google-account pairing yields an account e-mail and a phone id.

## Decision

- The adapter learns numbers after connecting, from two sources: the settings event
  (`Settings.SIMCards[].SIMData.InternationalPhoneNumber`, falling back to a formatted
  number that starts with `+`) and conversation events (participants with `IsMe` and an
  E.164 `ID.Number`). Numbers are normalised to E.164, merged (at most 8), persisted in the
  session material and reported as `SelfNumbers`.
- The engine accepts the session only if the known numbers include exactly the expected
  number. It checks after pairing, before every dial with a stored session, and whenever
  new numbers arrive. Until the check passes the state stays `connecting`, sends are
  refused and every data event is refused (so it is not acknowledged and is redelivered
  after the check passes and the engine redials).
- If no number is learnt within 60 seconds of pairing (or of the first connection of a
  stored session that never learnt one), the engine fails closed exactly like a mismatch:
  `disconnected(owner_mismatch)`, a `PairingRejected(owner_unknown)` notification, a remote
  unpair retried with backoff until it succeeds, the session wiped, then `unpaired`.

## Consequences

- Phones whose SIM does not expose its MSISDN and that have no conversation with a numbered
  self participant cannot be paired. This is the intended fail-closed behaviour; operators
  see `owner_unknown` rather than a silently unverified session.
- A phone that later reports only other numbers (SIM swap) is rejected and unpaired.
