# Ultra Fast Sync

## Scope

Made `frs` substantially faster for repeated SSH pushes by adding cache-backed scanning, packed/compressed payloads, rsync-style block deltas, and remote copy reuse.

## Approach

- Committed the existing CLI as the baseline.
- Added default-on SQLite metadata caches on both machines under `.frs-cache/frs.db`.
- Made manifest scanning parallel and reused cached BLAKE3 checksums when file fingerprints matched.
- Added bundle frames for small files and adaptive zstd compression.
- Added receiver block signatures and sender delta operations for large changed files.
- Added remote-side copy reuse for renamed files with matching content hashes.

## Changes

- `src/cache.rs`: SQLite metadata cache load/update/delete helpers.
- `src/scan.rs`: parallel scan path and cache-aware checksum reuse.
- `src/delta.rs`: block signatures, weak/strong matching, delta generation, delta apply.
- `src/transfer.rs`: adaptive payload compression and decoding.
- `src/model.rs`: cache options, compression modes, bundle headers, delta ops, copy actions, expanded stats.
- `src/protocol.rs`: bundle and delta frame variants.
- `src/planner.rs`: delta planning and remote copy planning.
- `src/sender.rs`: bundled small-file send, delta send, updated stats.
- `src/receiver.rs`: cache updates, bundle receive, delta receive, remote copy before deferred delete.
- `src/main.rs`: cache, compression, bundle, and delta CLI flags.
- `tests/`: cache scan, planner, bundle, delta, and remote-copy coverage.
- `README.md`: updated performance model and usage examples.

## Verification

- `cargo fmt --check` passed.
- `cargo test` passed.
- `cargo build --release` passed.

## Commit History

- `b04a5ee` Initial fast remote sync CLI
- `d18c6c4` Add metadata cache and parallel scanning
- `d57fc48` Pack and compress small file transfers
- `d6289d7` Add block delta transfer for large files
- Final commit for remote copy reuse, docs, and verification follows this entry.

## Residual Risks / Follow-Ups

- The delta builder currently reads the source file into memory. It is correct and covered, but a streaming delta builder would reduce peak memory for very large files.
- Push mode remains the only public sync direction.
- The remote binary still needs to be installed before use.

