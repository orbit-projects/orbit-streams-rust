# ADR 0001: Compatible process host boundary

- Status: Accepted
- Date: 2026-12-23
- Decision owners: Orbit maintainers

## Context

`orbit-streams-rust` implements the process side of Orbit's versioned plugin protocol. Its docs and
benchmark previously claimed that Python `orbit-core` supplied a host through a
`process-plugins` extra and importable `ProcessPlugin` class. The supported Core package has the
protocol schema but does not provide that host API. The Rust runtime can interoperate with any host
that implements the documented handshake, lifecycle, authentication, and typed capability frames.

## Decision

Describe this crate as a process runtime implementing the Orbit process-plugin protocol. Process
supervision remains the responsibility of an independently supplied compatible host. The benchmark
accepts a host factory that implements the Python `orbit_streams.ProcessInvoker` contract plus
startup and shutdown methods. It does not import or install Core's nonexistent host extra.

## Alternatives considered

- Add a Core host implementation to the Rust SDK: rejected because process supervision is a host
  responsibility and would couple this capability package to application lifecycle policy.
- Keep Core named as the concrete host: rejected because the referenced public Python API is absent
  and the benchmark would fail at import time.
- Remove benchmarking support: rejected because the measured comparison remains useful when an
  application supplies a compatible host and records its configuration.

## Consequences

Existing Rust plugin behavior and wire schemas are unchanged. Users must provide their own host to
launch and configure the executable. Benchmark results now identify the host as an external input
and cannot be treated as evidence of Core interoperability. The Python bridge contract test uses a
deterministic fake and does not establish Rust executable interoperability.

## Evidence

The repository CI exercises Rust 1.85 and stable with formatting, tests, Clippy, and the release
example build. Concrete host conformance remains unverified until a compatible host is available.
