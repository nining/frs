# Benchmarking

Use `scripts/benchmark_profiles.sh` to exercise the sync paths that matter for deployment workloads:

- many tiny files with cold cache
- many tiny files with warm unchanged cache
- large file seed transfer
- large file small-edit delta transfer
- remote rename/copy reuse

Build first:

```bash
cargo build --release
```

Run against a disposable remote directory:

```bash
FRS_BENCH_DEST='deploy@example.com:/tmp/frs-bench' \
FRS_BENCH_SSH_CONTROL="$HOME/.ssh/frs-bench-%r@%h:%p" \
scripts/benchmark_profiles.sh
```

The remote host must have a compatible `frs` binary in PATH, or set `FRS_BIN` locally and pass `--remote-program` by editing the script invocation if you are testing a non-PATH install.

You can install the remote binary first:

```bash
frs install-remote deploy@example.com:/usr/local/bin/frs --local-bin target/release/frs
```

Set `FRS_BENCH_KEEP=1` to keep the generated local profile data after the run. The script always uses `--delete` and should point at a disposable remote path.

The benchmark script is intentionally not part of `cargo test` because it mutates a real remote path and depends on SSH credentials.

