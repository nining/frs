# Transfer Pipeline And Benchmarks

## Scope

Completed the remaining ultra-fast sync work after metadata caching, bundles, compression, deltas, and remote copy reuse.

## Approach

- Added a bounded producer/consumer sender pipeline so bundle compression and delta construction can run ahead of SSH writes.
- Kept large whole-file transfers as direct streaming jobs to avoid reading large files into memory.
- Added first-class SSH ControlMaster/ControlPersist flags for frequent small syncs.
- Added a benchmark harness that generates representative sync profiles and runs them against a disposable remote destination.

## Changes

- `src/sender.rs`: ordered transfer job planning, bounded transfer preparation thread, `--transfer-window` plumbing.
- `src/main.rs`: `--transfer-window`, `--ssh-control-path`, and `--ssh-control-persist` flags.
- `src/remote.rs`: SSH ControlMaster argument generation and validation.
- `scripts/benchmark_profiles.sh`: repeatable benchmark profile runner.
- `docs/benchmarking.md`: benchmark usage and safety notes.
- `README.md`: documented transfer window, SSH reuse, and benchmark docs.

## Verification

- `cargo fmt --check` passed.
- `cargo test` passed.
- `cargo build --release` passed.

## Residual Risks / Follow-Ups

- The benchmark harness requires a real SSH destination and is intentionally not run as part of unit tests.
- Delta preparation still reads the changed source file into memory. A future streaming delta generator would reduce peak memory for very large files.

