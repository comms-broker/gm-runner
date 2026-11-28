# ADR 0002: What "handed on before acknowledged" can guarantee on libgm

Status: accepted

## How libgm acknowledges

- `readLongPoll` reads the stream on one goroutine through a `bufio.Reader`, and for every
  complete payload calls `HandleRPCMsg` synchronously.
- `HandleRPCMsg` calls `queueMessageAck(responseID)` *before* it dispatches the event to
  the handler, also for payloads it fails to decrypt or decode.
- Queued ids are sent by `sendAckRequest`: from a 5 s ticker goroutine, once 2 s after
  connect (`postConnect`), and inline on `GaiaLoggedOut`. A failed ack request re-queues
  its ids (up to 1024) for the next tick. There is no public way to delay or filter acks.

## Decision

The adapter gives every `libgm.Client` an HTTP transport (`ackGate`) that sits under
libgm:

1. It wraps the `ReceiveMessages` body. Between a body `Read` that returned bytes and the
   next `Read` call, the gate is *busy*. Because libgm reads with a 32 KiB buffer (larger
   than bufio's), the underlying `Read` is entered again only after bufio is drained and
   every complete payload in those bytes has been dispatched, so "busy" covers the whole
   span from `queueMessageAck` to the handler returning.
2. An `AckMessages` request made while busy fails in the transport; libgm re-queues the ids
   and retries on its next tick.
3. When the engine refuses an event (the handler returns false: the inbox write failed, the
   owner check is pending, the engine is stopping), the adapter taints that client: none of
   its ack requests is ever sent again. The supervisor then drops the connection and dials
   a new client (with backoff for inbox failures; at once after a pending owner check
   passes).

## Guarantee

- Achieved: no acknowledgement for a payload reaches Google before the engine's handler
  has returned true for the event(s) in it; a refused payload is never acknowledged by
  that client. Verified against real libgm code in `internal/gm/client_test.go`.
- Relied on, not guaranteed by libgm: Google redelivers unacknowledged payloads on a later
  long poll (libgm marks such replays with the startup ack count and `IsOld`; the adapter
  forwards them with `Redelivered`). For messages, edits and deletions delivery is at least
  once; the inbox must deduplicate by chat and message id.
- Conversation metadata is not redelivered: libgm's `handleUpdatesEvent` drops every
  `IsOld` conversation event without calling the handler (and acks it), and it drops `IsOld`
  user alerts too. A refused `Conversation` (an inbox failure, or any conversation while the
  owner check is pending, which covers every conversation event of the first connection
  after a QR pairing, or one that a long poll parses after the engine abandoned its
  connection) is therefore lost from the event stream. The adapter compensates: it
  remembers the ids of refused conversations (at most 256, oldest dropped first) and, after
  the next connection opens, fetches each with `GetConversation` and delivers the result
  like a live event; an id is forgotten once a delivery is taken or the phone does not know
  the conversation. The guarantee for metadata is therefore at least once *for the latest
  state* of a conversation the runner has seen refused, as long as the phone answers within
  30 seconds per conversation on some later connection and no more than 256 are pending;
  intermediate states are not reproduced, and refused conversations are forgotten across a
  process restart.
- Not achievable: payloads libgm cannot decrypt or decode are acknowledged without ever
  reaching the handler; status-only updates and duplicates libgm drops in its 8-entry dedup
  ring are acknowledged too. Acks queued for events that *were* taken are lost when a
  tainted or superseded client is discarded, which causes duplicates, not loss.
