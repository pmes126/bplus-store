# Contributing

## Toolchain

- Rust **1.85+** (`rust-version` in `Cargo.toml`; edition 2024).
- CI runs the latest stable toolchain. Newer `rustfmt` and `clippy` releases can disagree
  with older ones, so run `rustup update stable` before checking locally.

## Before pushing

These are the commands CI runs (`.github/workflows/ci.yml`), with `RUSTFLAGS=-Dwarnings`:

```bash
cargo fmt --check
cargo check --all-targets
cargo clippy --all-targets -- -A clippy::enum_variant_names
cargo test --tests
cargo bench --no-run
```

Also run the failpoint-driven tests, which CI does not:

```bash
cargo test --tests --features failpoints
```

## Tests

Tests live in `src/tests/`, one module per area (`api_db`, `concurrent_stress`,
`epoch_tests`, `range_iter`, `tree_ops`, `txn_commit`, ...); run one with
`cargo test <module>`. Test-only code is gated by `cfg(test)` or the `testing` feature.

Concurrency regression tests are probabilistic. Before relying on one, check that it fails
reliably without the fix: `concurrent_writers_never_walk_reclaimed_pages`, for example, is
most sensitive when the system temp dir is tmpfs.

## Documentation

`README.md` (usage), `ARCHITECTURE.md` (internals), `ROADMAP.md` (open work only), and
`CHANGELOG.md` (an `[Unreleased]` entry for every user-visible change or bug fix). Keep
them in step with the code in the same pull request.
