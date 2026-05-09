# Fast Remote Sync

`frs` is a Rust CLI for fast, rsync-style directory pushes over SSH.

It opens one SSH session, runs `frs server` on the destination host, compares source and destination manifests, then streams only the changed bytes requested by the receiver.

## Features

- Local directory contents to remote host: `frs push ./site deploy@example.com:/srv/site`
- Single SSH connection for the whole sync
- Recursive directory sync
- Default-on SQLite metadata caches on both machines
- Parallel manifest scanning and cached BLAKE3 checksum reuse
- Size and mtime comparison by default, with checksum verification available through `--checksum`
- Packed small-file transfer frames
- Adaptive zstd payload compression
- Block-delta transfer for large changed files
- Remote copy reuse for renamed files with matching content hashes
- Remote delete support with `--delete`
- Dry-run planning with `--dry-run` or `-n`
- Exclude patterns with repeated `--exclude`
- Unix mode and mtime preservation by default
- Symlink recreation
- Optional SSH compression with `--ssh-compression`

## Install

Build the binary:

```bash
cargo build --release
```

Install `target/release/frs` on both the local machine and the remote host. The remote binary must be reachable as `frs` in the SSH command path, or passed explicitly:

```bash
frs push ./public deploy@example.com:/srv/public --remote-program /usr/local/bin/frs
```

Bootstrap a remote host:

```bash
frs install-remote deploy@example.com:/usr/local/bin/frs --local-bin target/release/frs
```

## Usage

```bash
frs push [OPTIONS] <SOURCE> <[user@]host:/path>
```

Examples:

```bash
frs push ./public deploy@example.com:/srv/www
frs push ./public deploy@example.com:/srv/www --delete
frs push ./public deploy@example.com:/srv/www -n --delete
frs push ./public deploy@example.com:/srv/www --exclude target/ --exclude '*.log'
frs push ./public deploy@example.com:/srv/www --checksum --compression zstd
frs push ./public deploy@example.com:/srv/www --delta-threshold 1048576 --delta-block-size 65536
frs push ./public deploy@example.com:/srv/www --ssh-control-path "$HOME/.ssh/frs-%r@%h:%p" --ssh-control-persist 5m
frs push ./public deploy@example.com:/srv/www --ssh-arg=-p --ssh-arg=2222
```

`SOURCE` syncs the contents of the directory into the destination root, not the directory name itself.

## Performance Model

`frs` keeps a metadata cache in `.frs-cache/frs.db` under both the local source root and the remote destination root. The cache is automatically excluded from sync and delete decisions. Use `--no-cache` to disable it, `--cache-db` to move the local database, or `--remote-cache-db` to move the remote database.

Interrupted direct file transfers leave deterministic partials under `.frs-cache/partials`. A later run with the same source checksum resumes from the partial length instead of sending the file from byte zero.

Changed files at or below `--small-file-threshold` are packed into bundle frames to reduce per-file protocol overhead. Bundled payloads use `--compression auto` by default, which skips known compressed media/archive formats and keeps the raw payload if zstd does not help.

Changed files at or above `--delta-threshold` use receiver block signatures. The sender emits copy/data operations so the receiver reconstructs the new file from existing remote blocks plus literal changed bytes.

When a source file has the same content hash as an existing remote file at another path, the receiver copies it locally and avoids network transfer. This makes renames and moves cheap, especially with `--delete`.

`--transfer-window` controls how many prepared transfer frames can be buffered ahead of the SSH writer. Increasing it can help when compression or delta generation is CPU-heavy, at the cost of memory.

Use `--ssh-control-path` with `--ssh-control-persist` for frequent small syncs. This enables SSH ControlMaster reuse without spelling out raw `ssh -o` arguments.

See [docs/benchmarking.md](docs/benchmarking.md) for repeatable performance profiles.

The sender and receiver negotiate protocol version/features during startup. Mismatched binaries fail before payload transfer.

## Integration Testing

The default test suite uses in-process protocol tests and does not require SSH. To run the opt-in SSH e2e test, point it at a disposable remote path:

```bash
FRS_E2E_DEST='deploy@example.com:/tmp/frs-e2e' cargo test --test ssh_e2e -- --nocapture
```

Set `FRS_E2E_REMOTE_PROGRAM` if the remote binary is not named `frs`.

## Current Limitations

- Only push mode is implemented.
- Local and destination hosts must be Unix-like. The crate intentionally fails to compile on non-Unix targets today.
- Remote stdout is reserved for the protocol; shell startup scripts for non-interactive SSH sessions must not print banners.

## Verification

```bash
cargo fmt --check
cargo test
cargo build --release
```
