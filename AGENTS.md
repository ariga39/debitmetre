# debitmetre project guidance

## Gateway tests

- Test observable behavior through the HTTP, audit, and startup interfaces described in [DESIGN.md §10](docs/DESIGN.md#10-tdd-seams-pre-confirmed).
- Use a fake upstream in CI. Derive expected results from the protocol, synthetic fixtures, or independently verified examples.

## Public repository and privacy

- Keep credentials, recoverable secrets, personal data, and machine identifiers out of commits, including logs and fixtures.
- Use synthetic examples such as `gateway.example.com` and `machine-a`.

## Runtime scope

- Per-client quotas, concurrency policies, admission queues, and complex memory scheduling are outside the current gateway scope.
- jemalloc is the Linux runtime baseline.

## Community reuse

- Check mature libraries and [orihsus](https://github.com/ariga39/orihsus) for compatible forwarding, streaming, usage parsing, and audit components. [ADR 0002](docs/adr/0002-independent-rust-transparent-proxy.md) explains the gateway boundary.
- Prefer compatible components. Document the technical reason for a custom implementation when existing options conflict with gateway behavior or introduce disproportionate dependencies.
- Pin the source revision for copied or adapted code and preserve required licenses and notices.
