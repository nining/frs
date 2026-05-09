#!/usr/bin/env bash
set -euo pipefail

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  cat <<'USAGE'
Usage:
  FRS_BENCH_DEST='user@host:/tmp/frs-bench' scripts/benchmark_profiles.sh

Environment:
  FRS_BIN                 frs binary to run, default: target/release/frs
  FRS_BENCH_DEST          remote destination in [user@]host:/path form, required
  FRS_BENCH_WORKDIR       local temp workdir, default: mktemp directory
  FRS_BENCH_KEEP          keep local workdir when set to 1
  FRS_BENCH_SSH_CONTROL   optional SSH ControlMaster socket path
USAGE
  exit 0
fi

frs_bin="${FRS_BIN:-target/release/frs}"
dest="${FRS_BENCH_DEST:-}"
if [[ -z "$dest" ]]; then
  echo "FRS_BENCH_DEST is required, for example: deploy@example.com:/tmp/frs-bench" >&2
  exit 2
fi

if [[ ! -x "$frs_bin" ]]; then
  echo "frs binary is not executable: $frs_bin" >&2
  echo "Run cargo build --release first or set FRS_BIN." >&2
  exit 2
fi

if [[ -n "${FRS_BENCH_WORKDIR:-}" ]]; then
  workdir="$FRS_BENCH_WORKDIR"
  mkdir -p "$workdir"
else
  workdir="$(mktemp -d "${TMPDIR:-/tmp}/frs-bench.XXXXXX")"
fi

cleanup() {
  if [[ "${FRS_BENCH_KEEP:-0}" != "1" ]]; then
    rm -rf "$workdir"
  fi
}
trap cleanup EXIT

source_dir="$workdir/src"
mkdir -p "$source_dir"

ssh_reuse_args=()
if [[ -n "${FRS_BENCH_SSH_CONTROL:-}" ]]; then
  ssh_reuse_args=(--ssh-control-path "$FRS_BENCH_SSH_CONTROL" --ssh-control-persist 5m)
fi

run_sync() {
  local label="$1"
  shift
  echo
  echo "== $label =="
  /usr/bin/time -p "$frs_bin" push "$source_dir" "$dest" --delete --checksum "${ssh_reuse_args[@]}" "$@"
}

write_tiny_files() {
  rm -rf "$source_dir"
  mkdir -p "$source_dir/tiny"
  for i in $(seq 1 3000); do
    printf 'tiny file %05d\n' "$i" > "$source_dir/tiny/file-$i.txt"
  done
}

write_large_file() {
  mkdir -p "$source_dir/large"
  python3 - "$source_dir/large/blob.bin" <<'PY'
import pathlib
import sys

path = pathlib.Path(sys.argv[1])
block = (b"0123456789abcdef" * 4096)
with path.open("wb") as f:
    for _ in range(256):
        f.write(block)
PY
}

mutate_large_file() {
  python3 - "$source_dir/large/blob.bin" <<'PY'
import pathlib
import sys

path = pathlib.Path(sys.argv[1])
with path.open("r+b") as f:
    f.seek(3 * 1024 * 1024)
    f.write(b"FRS_DELTA_MUTATION" * 64)
PY
}

rename_profile() {
  rm -rf "$source_dir"
  mkdir -p "$source_dir/renames"
  for i in $(seq 1 200); do
    printf 'rename payload %05d\n' "$i" > "$source_dir/renames/old-$i.txt"
  done
  run_sync "rename profile seed"
  for i in $(seq 1 200); do
    mv "$source_dir/renames/old-$i.txt" "$source_dir/renames/new-$i.txt"
  done
}

echo "workdir: $workdir"
echo "dest:    $dest"

write_tiny_files
run_sync "many tiny files, cold cache" --small-file-threshold 65536 --transfer-window 8
run_sync "many tiny files, warm cache unchanged" --small-file-threshold 65536 --transfer-window 8

write_large_file
run_sync "large file seed" --delta-threshold 1048576 --delta-block-size 65536
mutate_large_file
run_sync "large file small edit delta" --delta-threshold 1048576 --delta-block-size 65536

rename_profile
run_sync "remote rename reuse" --small-file-threshold 65536

echo
echo "benchmark profiles complete"

