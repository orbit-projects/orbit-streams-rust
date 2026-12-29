# Changelog

## Unreleased

- Run synchronous processor activation and cleanup off the async runtime, reject duplicate activation,
  and clean up active processors when the host stream ends.
- Remove current cross-repository host availability claims from public operations and architecture guides.
- Remove internal repository-convention notes and keep the process-host ADR package-scoped.
- Remove tracked benchmark bytecode and ignore Python cache artifacts.
- Remove a sibling-checkout install command from the example build guide.
- Remove dated local test, lint, and build results from the development guide.
- Clarify that process supervision requires an independently supplied compatible host.
- Remove the benchmark's dependency on the unavailable Core Python process-host API.
- Document the host contract, lifecycle owner, and remaining interoperability evidence gap.
