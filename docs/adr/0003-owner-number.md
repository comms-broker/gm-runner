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
  E.164 `ID.Number`). Numbers are normalised to E.164, merged (at most 8) and persisted in
  the session material. Each event that reveals numbers is reported as `SelfNumbers` with
  the numbers *that event* carried and `Complete`, which is true only for a settings event
  in which every SIM card yielded a number. A conversation reveals one SIM at a time, so
  its numbers are never complete.
- The session is verified as soon as any event, the pairing result or the stored numbers
  include the expected number. It checks after pairing, before every dial with a stored
  session, and whenever new numbers arrive. Until the check passes the state stays
  `connecting`, sends are refused and every data event is refused (so it is not
  acknowledged; see ADR 0002 for what is redelivered).
- A set of numbers without the expected one rejects the session only when it is complete
  (the phone listed a number for every SIM it has): then the expected number is definitely
  absent, whether the check is pending or already passed (a SIM swap). A partial set never
  rejects, because a dual-SIM phone reveals its other SIM's number later; stored numbers
  are always treated as partial.
- If the expected number is not seen within 60 seconds of pairing (or of the first
  connection of a stored session that has not been verified), the engine fails closed
  exactly like a mismatch: `disconnected(owner_mismatch)`, a `PairingRejected` notification,
  a remote unpair retried with backoff until it succeeds, the session wiped, then
  `unpaired`.

## Consequences

- Phones whose SIM does not expose its MSISDN and that have no conversation with a numbered
  self participant cannot be paired. This is the intended fail-closed behaviour; operators
  see `owner_unknown` rather than a silently unverified session.
- A phone that later reports complete SIM data without the expected number (SIM swap) is
  rejected and unpaired. A phone whose settings list a SIM without a readable number never
  produces a complete set, so a later swap on such a phone is not detected from SIM data.
