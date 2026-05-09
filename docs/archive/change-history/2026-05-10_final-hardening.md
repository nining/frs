# Final Hardening

## Scope

Completed the remaining practical hardening items for the fast remote sync tool.

## Changes

- Added Unix-only compile guard.
- Added `frs install-remote` bootstrap command in the previous step and documented it here.
- Added opt-in SSH e2e integration test controlled by `FRS_E2E_DEST`.
- Documented resumable partials, protocol negotiation, remote install, benchmark prerequisites, and Unix-only support.

## Verification

- `cargo fmt --check` passed.
- `cargo test` passed.
- `cargo build --release` passed.

## Residual External Work

- Real SSH e2e and benchmark runs require a disposable remote destination. They are now scripted/configurable but were not run without `FRS_E2E_DEST` / `FRS_BENCH_DEST`.

