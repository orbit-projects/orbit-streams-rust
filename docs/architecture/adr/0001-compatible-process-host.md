# ADR 0001: Compatible process host boundary

- Status: Accepted
- Date: 2026-12-23
- Decision owners: Orbit maintainers

## Context

`orbit-streams-rust` implements the process side of Orbit's versioned plugin protocol. Earlier docs
claimed a concrete Python host, optional dependency, and importable host class that this project
does not define or ship. The Rust runtime can interoperate with a host that implements the documented
handshake, lifecycle, authentication, and typed capability frames.

## Decision

Describe this crate as a process runtime implementing the Orbit process-plugin protocol. Process
supervision remains the responsibility of an independently supplied compatible host. The benchmark
accepts a host factory that implements the Python `orbit_streams.ProcessInvoker` contract plus
startup and shutdown methods. It does not import or install Core's nonexistent host extra.

## Alternatives considered

- Add a Core host implementation to the Rust SDK: rejected because process supervision is a host
  responsibility and would couple this capability package to application lifecycle policy.
- Name a concrete host as a dependency: rejected because this crate does not include or require a
  particular process supervisor.
- Remove benchmarking support: rejected because the measured comparison remains useful when an
  application supplies a compatible host and records its configuration.

## Consequences

Users must provide their own host to launch and configure the executable. Benchmark results identify
the host as an external input and do not establish host interoperability. The Python bridge contract
test uses a deterministic fake and does not establish Rust executable interoperability.

## Evidence

The repository CI exercises Rust 1.85 and stable with formatting, tests, Clippy, and the release
example build. Concrete host conformance remains unverified until a compatible host is available.
