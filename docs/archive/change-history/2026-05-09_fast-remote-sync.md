# Fast Remote Sync

## Scope

Created a new Rust CLI, `frs`, that syncs a local directory's contents to a remote host over SSH with rsync-style planning and receiver-side apply behavior.

## Approach

- Followed the referenced agent rules from `../pie-swap`, `../panda-api`, and `../sunswap_analyzer`.
- Created `.work/feat-fast-remote-sync/` with brief, research, and plan artifacts.
- Used a single SSH session that runs `frs server` remotely.
- Built a versioned JSON-line control protocol with raw file payload streaming.
- Kept the first implementation manifest-based: changed files are transferred whole after size/mtime or checksum comparison.

## Changes

- `.gitignore`: ignores `target/`, `.work/`, and temporary files.
- `Cargo.toml` / `Cargo.lock`: Rust crate and dependency lockfile.
- `README.md`: install, usage, features, limitations, and verification commands.
- `src/main.rs`: CLI command parsing for `push` and hidden `server`.
- `src/error.rs`: shared typed errors.
- `src/model.rs`: manifests, sync options, plan actions, transfer headers, stats.
- `src/filter.rs`: exclude pattern expansion and matching.
- `src/scan.rs`: directory manifest scanning and optional BLAKE3 hashing.
- `src/planner.rs`: source/destination diff planning.
- `src/protocol.rs`: protocol frame serialization.
- `src/remote.rs`: remote target parsing and SSH process startup.
- `src/sender.rs`: local push workflow.
- `src/receiver.rs`: remote receiver apply workflow.
- `tests/planner.rs`: planner behavior coverage.
- `tests/protocol_sync.rs`: local protocol integration test using Unix socket pairs.

## Verification

- `cargo fmt --check` passed.
- `cargo test` passed: 8 tests.
- `cargo build --release` passed.

## Consistency Review

| Area | Files Checked | Result |
| --- | --- | --- |
| CLI contract | `src/main.rs`, `README.md` | Commands and flags documented match the parser. |
| Protocol contract | `src/protocol.rs`, `src/sender.rs`, `src/receiver.rs`, `tests/protocol_sync.rs` | Frame flow is covered by integration test. |
| Sync planning | `src/model.rs`, `src/planner.rs`, `tests/planner.rs` | Plan actions and stats align with tests. |
| Filesystem apply | `src/receiver.rs`, `src/scan.rs`, `tests/protocol_sync.rs` | File, symlink, directory, and delete behavior covered. |
| Docs | `README.md`, this change-history entry | Usage and limitations describe the implemented behavior. |

## Residual Risks / Follow-Ups

- Whole-file changed transfers are less efficient than rsync's rolling-block delta for huge files with small edits.
- Pull mode and daemon mode are not implemented.
- Remote hosts must already have the `frs` binary installed.
- This directory is not a git repository, so no commit was created.

