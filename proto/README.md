# proto

The contracts a session runner shares with the core, under Apache-2.0 (see `LICENSE`).

| File | Contract |
| --- | --- |
| `commsbroker/runner/v1/runner.proto` | `RunnerService` (gRPC), the inbox envelope and the history blob record |
| `commsbroker/events/v1/events.proto` | The event envelope, JSON on the wire |
| `testdata/` | Test vectors for the byte formats in `docs/engineering/runner-contract.md` |

Each Go module generates the code into its own tree; nothing here is a Go module and no module imports another's generated code:

```sh
proto/gen.sh <out_dir> <go_import_prefix>
# core:        proto/gen.sh core/internal/gen github.com/comms-broker/comms.broker/core/internal/gen
# runners/wa:  proto/gen.sh runners/wa/internal/gen github.com/comms-broker/comms.broker/runners/wa/internal/gen
```

Requires `protoc` 34 or newer, `protoc-gen-go` and `protoc-gen-go-grpc` on `PATH`. The public `gm-runner` repository copies this directory verbatim.

Changes are additive within `v1`: new fields and enum values only, never a renumbering or a changed meaning. Every change is announced in its commit body.
