# ADR 0006: Session material and identifiers

Status: accepted

- Session material is one opaque byte slice: JSON `{"v":1,"auth":<libgm.AuthData>,
  "numbers":[...]}`. `AuthData` carries the request AES/HMAC keys, the refresh ECDSA key,
  the tachyon token, browser and mobile devices and, for Google-account sessions, the
  cookies. There are no push keys because push is never registered. The material is secret
  and is never logged or put in an event; a later phase encrypts it at rest.
- The client emits `SessionChanged` (no payload) after pairing, a token refresh, learning a
  number, logout and wipe; the caller then reads `Session()` and stores it, or deletes the
  stored row when it returns nil. libgm mutates `AuthData` from its own goroutines without
  a lock, so `Session()` should be called in reaction to `SessionChanged`, as the bridge does.
- The scripted fake's session is `{"v":1,"fake":true,"account":<E.164>,"numbers":[...]}`;
  a fake constructed with it comes up paired with the same account.
- Chat ids are `gm:` + the Google Messages conversation id (printable ASCII, at most 128
  bytes). Participant ids are `gm:` + E.164 with `+` when the address is an international
  number, otherwise `gm:` + the address lowercased with whitespace removed (digits only for
  formatted national numbers). The same contact under an RCS and an SMS conversation id
  therefore keeps one participant id. `ParseParticipantID` accepts only canonical forms.
- Messages carry the conversation-scoped participant key (`SenderKey`) next to the canonical
  sender, because a message can arrive before its conversation and the adapter never fetches
  inside the delivery path (a libgm request from the reader goroutine would deadlock).
