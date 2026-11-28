# ADR 0004: How edits and deletions surface

Status: accepted

## What libgm delivers

There is no edit or delete event in libgm. Every change to a message is a redelivery of the
whole `gmproto.Message` under the same `MessageID` in a `GET_UPDATES` message event:
delivery and read status changes, reactions (`Reactions`), media becoming downloadable
(a `MediaID` appearing where it was empty) and RCS edits (changed `MessageInfo` text) all
look alike. A deletion is the same message with status `MESSAGE_DELETED` (300). The bridge
connector distinguishes them by comparing a stored text hash and media ids
(`MessageWasEdited`) and maps `MESSAGE_DELETED` to a removal.

## Decision

- The adapter computes a fingerprint over subject, text parts and attachment references
  (media id, or the action id while pending). For outgoing messages the reference of an
  available attachment omits the media id, because the phone re-uploads what it sent and
  the id changes between status updates; the connector likewise ignores media changes on
  outgoing messages (`MessageWasEdited`). It remembers the fingerprint and the attachment
  descriptors of every message the engine *took* (bounded, 8192 entries, per process).
- An update that reports an attachment without media where the remembered message had a
  descriptor at the same position keeps the remembered descriptor, as the connector refuses
  to replace bridged media with an unavailable update (`ConvertEdit`). Such an update alone
  is therefore not an edit, and an edit of the text carries the old descriptor.
- First sighting: `Message` (with `Fingerprint`). Same fingerprint: nothing (status,
  reaction or duplicate). Different fingerprint: `Edit` with the full new content.
  `MESSAGE_DELETED`: `Revoke`. Reactions are ignored.
- `MESSAGE_DELETED` is dropped while the phone re-syncs its database: between the
  `MOBILE_DATABASE_SYNC_STARTED` and `MOBILE_DATABASE_SYNC_COMPLETE` user alerts the phone
  reports messages it still holds as deleted, and the connector ignores deletions in that
  window (`handlegmessages.go`). The flag survives reconnects, is cleared by pairing and
  wipe, and expires one hour after the start alert so a lost completion alert cannot hide
  real deletions forever (the connector has no such limit). The connector's second window,
  its own conversation list sync, does not exist here: the adapter never lists
  conversations.
- `OUTGOING_DELETED` and `INCOMING_DELETED` are dropped: the connector does not treat them
  as revocations and their meaning is not established. Tombstones (200–299), drafts and
  auto-downloading MMS placeholders are dropped; the completed MMS arrives later.

## Consequences

- After a restart the memory is empty: an edit made while the runner was down arrives as a
  `Message` with an id the inbox already holds and a different `Fingerprint`. The inbox must
  treat "known id, new fingerprint" as an edit.
- Media becoming available after a pending placeholder is reported as an `Edit`.
- After a restart an unavailable update of a message with media arrives as a `Message` with
  a pending attachment and a new `Fingerprint`; the inbox must not replace a descriptor it
  holds with a pending one.
