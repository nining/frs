# Fast Remote Sync

`frs` is a Rust CLI for fast, rsync-style directory pushes over SSH.

It opens one SSH session, runs `frs server` on the destination host, compares source and destination manifests, then streams only the changed files requested by the receiver.

## Features

- Local directory contents to remote host: `frs push ./site deploy@example.com:/srv/site`
- Single SSH connection for the whole sync
- Recursive directory sync
- Size and mtime comparison by default
- Optional BLAKE3 checksum comparison with `--checksum`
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
frs push ./public deploy@example.com:/srv/www --checksum --ssh-compression
frs push ./public deploy@example.com:/srv/www --ssh-arg=-p --ssh-arg=2222
```

`SOURCE` syncs the contents of the directory into the destination root, not the directory name itself.

## Current Limitations

- This first version transfers whole changed files. It does not yet implement rsync's rolling-block delta algorithm for small edits inside huge files.
- Only push mode is implemented.
- The destination host must be Unix-like for symlink and permission preservation.
- Remote stdout is reserved for the protocol; shell startup scripts for non-interactive SSH sessions must not print banners.

## Verification

```bash
cargo fmt --check
cargo test
cargo build --release
```

