# testdata

`seal_vectors.json` holds test vectors for the byte formats in `docs/engineering/runner-contract.md`: subkey derivation, sealed values (including values that must fail to open), `device_store` key hiding and the `wa` and `gm` wire ids. A runner's tests read it to prove they match the core.

The core regenerates it with `go test ./internal/seal -run TestVectors -update` from `core/`; a normal test run fails when the committed file is stale. Apache-2.0, like the rest of `proto/`.
