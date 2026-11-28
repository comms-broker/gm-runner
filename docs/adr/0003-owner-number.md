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
  include the expected number. It checks at start (so a stored session that is not dialed,
  as in `disconnected(restart_budget)`, still reports its identity), after pairing, before
  every dial with a stored session, and whenever new numbers arrive. `Status.Identity` is
  the expected number once the session is verified and empty otherwise. Until the check passes the state stays
  `connecting`, sends are refused and every data event is refused (so it is not
  acknowledged; see ADR 0002 for what is redelivered).
- A set of numbers without the expected one rejects the session only when it is complete
  (the phone listed a number for every SIM it has): then the expected number is definitely
  absent, whether the check is pending or already passed (a SIM swap). A partial set never
  rejects, because a dual-SIM phone reveals its other SIM's number later; stored numbers
  are always treated as partial.
- The 60 second window measures only time spent observing the phone: it runs while a
  connection is up and the phone is reachable, pauses while dialing, backing off,
  disconnected or `phone_unreachable`, and starts afresh each time the check becomes
  pending (after pairing, or a dial whose stored numbers lack the expected one).
- If the expected number is not seen within that window, the engine fails closed
  exactly like a mismatch: `disconnected(owner_mismatch)`, a `PairingRejected` notification,
  a remote unpair retried with backoff until it succeeds, the session wiped, then
  `unpaired`.
- Rejections reach the notifier only with the contract's reasons: `owner_mismatch`,
  `timeout`, `cancelled`, `already_paired`, `unsupported_method`, `engine_error`. An owner
  that is never seen (formerly `owner_unknown`) is reported as `owner_mismatch` and logged
  with the event `owner_unknown`. A pairing that completes after its attempt ended
  (formerly `superseded`, now reported as the reason that ended the attempt: `timeout`,
  or `cancelled` for `CancelPair` and a caller that gives up) gets no second notification,
  because that rejection was already sent when the attempt ended. Its session is unpaired
  remotely and wiped, logged with the event `pair_superseded`; the state is
  `disconnected(logged_out)` meanwhile, then `unpaired`. A declined or wrong emoji is
  `cancelled`; client failures are `engine_error`.
- Pairing attempts are not rate limited by the runner; the gateway's control plane limits
  them.

## Consequences

- Phones whose SIM does not expose its MSISDN and that have no conversation with a numbered
  self participant cannot be paired. This is the intended fail-closed behaviour; operators
  see `owner_mismatch` and the `owner_unknown` log event rather than a silently unverified
  session.
- A phone that later reports complete SIM data without the expected number (SIM swap) is
  rejected and unpaired. A phone whose settings list a SIM without a readable number never
  produces a complete set, so a later swap on such a phone is not detected from SIM data.
