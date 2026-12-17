<!-- Copyright 2026 Onehouse, Inc. -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Crate layout and visibility

Only `spurdb::server` is public. SpurDB is published to crates.io so that `cargo install spurdb` works, but the library inside the package is not a supported API: nothing outside this repository should depend on it. Keeping the other modules crate-private also lets the compiler report dead code.

## What is public

| Item | Visibility | Why |
|---|---|---|
| `spurdb::server` | `pub` | The `spurdb` binary is a one-line shim that calls `spurdb::server::main()`. |
| `common`, `writer`, `query_service`, `dashboard` | `pub(crate)`; `pub` with `test-util` | Integration tests in `tests/` are separate crates and need the internals. |

`test-util` is enabled only by the package's dev-dependency on itself (`spurdb = { path = ".", default-features = false, features = ["test-util"] }`). It must not turn on the default features, or every test build would compile DuckDB. A `cargo build`, `cargo install` or release build never activates dev-dependencies, so in those builds the internal modules are crate-private.

## Why this matters: dead-code detection

rustc does not report an unused item that is reachable through a public path. While every module was `pub`, the library could not report dead code, and unused items piled up. With the modules crate-private, the server is the only root. Anything the server cannot reach is an error under `-D warnings`.

## Test-only code

Code that only tests use (test constructors, accessors, the record-path precombine that the columnar path is compared against, the benchmark payload generator) is gated:

```rust
#[cfg(any(test, feature = "test-util"))]
pub fn with_store(/* ... */) -> Self { /* ... */ }
```

Unit tests see it through `cfg(test)`, and integration tests see it through `test-util`. Release binaries don't contain it.

## The production lint

`cargo test` and `cargo clippy --all-targets` build dev-dependencies, so `test-util` is on and dead code is invisible to them. CI therefore runs one more lint with the features of a shipped binary and without test targets:

```bash
cargo clippy --no-default-features --lib --bins --features profile,jemalloc,duckdb-engine,dashboard,grpc -- -D warnings
```

The pre-commit hook runs the same command. Without the `duckdb-engine` and `dashboard` features the server is not compiled, so nothing roots the internal modules; `src/lib.rs` allows dead code in those builds.
