# inbox: delivery guarantee

`Writer.Handle` returns true only after every row of the event was appended (or dropped, see below) and, for a direct conversation, after the link store recorded the conversation. On false the engine leaves the event unacknowledged and Google redelivers it.

- Delivery is at least once. Row ids are stable (`<id>`, `<id>.<n>`, the edit and revoke ids), so the reader deduplicates on (chat, id) and applies identity links, groups and contact names idempotently.
- Within one process, when the same event (the same ordered list of envelopes) is redelivered after a refusal, a row whose append returned success is not appended again. Identity links are always appended again. The memory holds the last 256 refused events.
- A row may still repeat: when an append committed but reported an error, after a restart, or when the memory overflowed.
- An append failing with `ErrTransient` or `ErrBacklogFull` is retried with backoff from 250 ms doubling to 5 s for at most 30 s, within the timeout of `Handle`; then the event is refused (`backlog_full` or `store_error`).
- An envelope that cannot be expressed is dropped as `invalid`; a payload over 1 MiB, plain or sealed, is dropped as `too_large`. Both are acknowledged without a row; the other rows of the event are still written.
- The identity link of a conversation is appended before its group or contact row. The link store is updated only after the rows were appended, so a crash or a store failure repeats the link instead of losing it.
