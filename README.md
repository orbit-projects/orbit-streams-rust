# Orbit Streams Rust

`orbit-streams-rust` is the Rust implementation of the provider-neutral stream-processing
capability also implemented by Python `orbit-streams`. It executes the application's compiled
batch processor inside a process managed by a compatible Orbit process host. Choose it for CPU-heavy
or memory-sensitive transforms after comparing the complete process path; Python remains the direct
in-process option.
Applications select and configure one implementation explicitly.

The implementation provides generated typed Protobuf messages, bounded batch validation, a
`BatchProcessor` contract, and a local gRPC runtime implementing the Orbit process-plugin protocol.
It transforms each bounded batch concurrently up to 16 calls, with backpressure beyond that bound.
The compatible host owns child lifecycle, configuration, health, authentication, and shutdown. The
process boundary is trusted same-user loopback, not a sandbox. This package does not provide broker
clients, durable delivery, acknowledgements, checkpoints, retries, or exactly-once semantics.

## Build and test

Requires Rust 1.85+, Cargo, and `protoc`.

```sh
cargo test --locked
cargo clippy --all-targets --all-features -- -D warnings
cargo build --release --locked --example append_plugin
```

`cargo run --release --example append_plugin` starts the process side of the protocol and expects a
compatible host to launch it. Its configuration is
`{"suffix":"..."}`. A Rust application can implement `BatchProcessor` and pass it to
`orbit_streams_rust::plugin::run`. The demo refuses values that would cross the shared 256 KiB
record limit. `run` defaults to 16 concurrent batches; use `run_with_options` with
`PluginOptions::new(1..=16)` to lower memory and CPU pressure for processors whose batches retain
large working sets. This is a resource bound, not a latency optimization guarantee.

To compare equivalent Python and Rust transforms, install `orbit-streams[process]`, build the example
in release mode, and provide a Python module with a compatible host factory:

```sh
python benchmarks/compare_runtimes.py --host-factory my_host:create_host \
  --rust-plugin "$(pwd)/target/release/examples/append_plugin" \
  --records 256 --payload-bytes 128 --iterations 500 --concurrency 16
```

The factory receives the executable path and JSON configuration bytes and returns an object with
async `activate()`, `invoke(method, request, response, *, timeout)`, and `deactivate()` methods.
`invoke` must implement the public `orbit_streams.ProcessInvoker` contract. This package does not
provide a concrete host. The benchmark also accepts `--operation checksum --rounds 10` to compare a
deterministic CPU-bound 32-bit rolling checksum in both languages. `suffix` measures a cheap
transform where process and serialization costs are expected to matter more.

The selected host supplies its own lifecycle, authentication, and transport behavior. To install the
Python bridge and build the example from a workspace with `orbit-streams` and this repository as
siblings:

```sh
python -m pip install -e "../orbit-streams[process,dev]"
cargo build --release --locked --example append_plugin
```

This does not test Rust-to-host interoperability. A deterministic test of Python's public
`ProcessInvoker` contract lives in `orbit-streams`; a concrete host must provide its own integration
evidence. Results from the benchmark are local measurements and do not represent broker throughput,
multi-process contention, or a production workload.

## Performance and safety

Rust can reduce per-record transformation overhead for suitable CPU-bound processors. The local
gRPC call, Protobuf encoding, copying, process scheduling, and Python conversion also cost time;
this SDK does not claim that Rust is faster end to end. Benchmark with the application's batch size,
payload distribution, transformation, process lifetime, and serialization included. Avoid sending
secrets through record representations or logs. Processor code has the host application's OS
privileges.

The capability schema is mirrored from `orbit-streams/proto/orbit/streams/v1/stream_processing.proto`;
the lifecycle schema is mirrored from Orbit's `process_plugin.proto` contract. Generated code is
built from the checked-in schemas. This is a **v0.1.0-alpha review candidate** and requires Rust
1.85 or later. Protocol compatibility, concrete-host interoperability, hosted release evidence,+supply-chain provenance, and representative performance characterization remain open release gates.
The alpha status is not a production certification.

Licensed under Apache-2.0.

## Documentation

The package-specific guides cover [architecture](docs/architecture/overview.md), [operations and security](docs/operations/README.md), and [development](docs/development/README.md), with [security guidance](docs/security/overview.md). The [documentation index](docs/README.md) links to the full package overview and project policies.

