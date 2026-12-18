<!-- Copyright 2026 Onehouse, Inc. -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Contributing to SpurDB

Bug reports, fixes, features and docs improvements are all welcome. Everyone taking part follows the [Code of Conduct](CODE_OF_CONDUCT.md). By contributing, you agree that your contributions are licensed under the [Apache License 2.0](LICENSE.txt).

- [Issues](#issues)
- [Development setup](#development-setup)
- [Local development stack](#local-development-stack)
- [Checks before you push](#checks-before-you-push)
- [Conventions](#conventions)
- [Pull requests](#pull-requests)
- [Code organization](#code-organization)
- [Dependency licenses](#dependency-licenses)

## Issues

Open an issue with the bug report or feature request template. For anything beyond a small fix, open the issue before writing code, so the approach is agreed first.

A change to a design invariant always needs an issue. [AGENTS.md](AGENTS.md) lists the invariants that tests enforce, such as what an acknowledgement means, cancellation safety and newest-version-wins deduplication. Read it before changing the writer or a storage implementation.

Report a security vulnerability privately, as [SECURITY.md](SECURITY.md) describes, and not in a public issue.

## Development setup

Install the build tools, Rust and Node 24 as in the README's [Build from source](README.md#build-from-source). The toolchain is pinned to Rust 1.98.0 with Clippy and rustfmt in `rust-toolchain.toml`. Use the pin: another toolchain runs a different Clippy than CI and can pass code that CI rejects.

The local scripts also need `git` and `curl`. Debug, release and check builds together take about 40 GB in `target/`. Some tasks need more tools:

| Task | Also needs |
|---|---|
| Smoke test | `python3` and [uv](https://docs.astral.sh/uv/) |
| Local development stack | `jq` and `openssl` |
| `iceberg-rest` mode of the local scripts | Docker |
| Prebuilt DuckDB libraries and license notices | `jq` and `python3` |

Clone the repository, enable the pre-commit hook, and run the smoke test to confirm the environment works:

```bash
git clone https://github.com/onehouseinc/SpurDB.git
cd SpurDB
git config core.hooksPath .githooks
bash scripts/local-e2e/run.sh parquet
```

The smoke test builds the server, writes a trace file, reads it back and stops. Its first run compiles DuckDB and can take several minutes. It also accepts `iceberg` and `iceberg-rest`. It listens on ports 14318 to 14324, which `LOCAL_E2E_PORT` moves, and leaves its data in a temporary directory whose path it prints.

To run the server from the checkout, build the dashboard and use `cargo run`. Without the dashboard build the server still compiles, and `/` serves a frontend-not-built page. The server uses the default ports and creates `./spurdb-read-cache` in the current directory; see [Start the server](README.md#start-the-server) to change either:

```bash
npm --prefix dashboard ci
npm --prefix dashboard run build
cargo run --release --bin spurdb -- start-server --storage-path ./spurdb-data
```

## Local development stack

One script builds the dashboard and the server, starts all services, loads one synthetic trace and runs a UI smoke check. It prints the service addresses and runs until Ctrl-C. The UI is on `127.0.0.1:8080` and the other listeners are on ports 24318 to 24323. Stop any SpurDB server already on 8080 first, or move the stack: on macOS the script can bind `127.0.0.1:8080` beside a server listening on all interfaces, and then answers that address in its place.

```bash
bash scripts/local-dashboard/up.sh
```

| Option | Effect |
|---|---|
| `iceberg`, `parquet` or `iceberg-rest` as the first argument | Table format and catalog. The default is `iceberg` with a SQLite catalog |
| `--traces-dir <directory>` | Loads your own traces instead of the synthetic one |
| `--check` | Exits after the smoke check |
| `LOCAL_DASHBOARD_TRICKLE=N` | Adds one synthetic trace every N seconds while the stack runs |
| `LOCAL_DASHBOARD_ADDR=host:port` | Address of the UI. The default is `127.0.0.1:8080` |
| `LOCAL_DASHBOARD_PORT=N` | First of the five other ports. The default is `24318`, which is the stack's writer |

```bash
bash scripts/local-dashboard/up.sh parquet --traces-dir /absolute/path/to/traces --check
```

To load traces into a server that is already running, pass its writer address and a directory or a single file. A server started with `spurdb start-server` writes on 4318, and the stack above on 24318:

```bash
bash scripts/local-dashboard/upload.sh --url http://127.0.0.1:4318 /absolute/path/to/traces
```

The uploader reads `.json` and `.jsonl` files recursively. Each must hold non-empty OTLP/JSON export requests with `resourceSpans`. It checks JSON syntax and request shape across all files before sending anything, keeps trace IDs and timestamps, requires HTTP `200` for every write, and never changes the input files. `--validate-only` checks the input without contacting a server. In the UI, pick a time range that covers the traces' own timestamps.

## Checks before you push

CI must be green before review. Run the checks that match what you changed.

**Rust.** The pre-commit hook runs these commands when a commit touches Rust sources, `Cargo.toml`, `Cargo.lock` or `rust-toolchain.toml`. They are CI's main lint and test commands plus a build of the query path without DuckDB:

```bash
F=$(sed -n 's/^[[:space:]]*SINK_FEATURES:[[:space:]]*//p' .github/workflows/ci.yml | head -1 | tr -d "\"'")
cargo fmt --all --check
cargo clippy --no-default-features --all-targets --features "$F" -- -D warnings
cargo check --no-default-features --lib --features read
cargo test --no-default-features --features "$F"
cargo clippy --no-default-features --all-targets --features duckdb-engine,dashboard,grpc -- -D warnings
cargo clippy --no-default-features --lib --bins --features profile,jemalloc,duckdb-engine,dashboard,grpc -- -D warnings
cargo test --no-default-features --features duckdb-engine,dashboard,grpc --lib query_service
cargo test --no-default-features --features duckdb-engine,dashboard,grpc --lib query_snapshot_tests
cargo test --no-default-features --features duckdb-engine,dashboard,grpc --lib server
cargo test --no-default-features --features duckdb-engine,dashboard,grpc --test read_path --test dashboard --test server
```

Every cargo command passes `--no-default-features` and names its features. The default features compile DuckDB from source, which is what `cargo install` ships; the checks use `duckdb-engine`, which links DuckDB's prebuilt library instead. `SPURDB_HOOK_SKIP_DUCKDB=1 git commit` skips the last six commands locally, and CI still runs them.

CI links DuckDB's checksum-verified static library. To do the same locally, export the helper's variables before running the checks, and set `LOCAL_E2E_READ_FEATURES=duckdb-engine` to reuse them in the smoke test:

```bash
set -a; eval "$(bash scripts/duckdb-prebuilt.sh "$HOME/.cache/spurdb-duckdb")"; set +a
```

**Dashboard.** Run the TypeScript check, the unit tests and the production build:

```bash
npm --prefix dashboard ci
npm --prefix dashboard run check
npm --prefix dashboard run build
```

For a change to browser behavior, also run the Playwright test. Compile its Rust fixture first, then install Chromium:

```bash
cargo test --no-default-features --features dashboard,duckdb-engine --test dashboard --no-run
(cd dashboard && npx playwright install chromium)
npm --prefix dashboard run e2e
```

Playwright starts its own services on `127.0.0.1:4173`, so the local development stack does not need to be running. On Linux, `npx playwright install --with-deps chromium` also installs Chromium's system packages and can need administrator access.

**Every change.** These two run in seconds and CI fails without them:

```bash
bash scripts/check-terminology.sh
bash scripts/check-license-headers.sh
```

CI also checks dependency licenses and that the project builds without credentials. [The CI workflow](.github/workflows/ci.yml) is the full list.

## Conventions

- **One change per branch and pull request.** Branch from `main` and keep pull requests small. If a large one is unavoidable, put renames, moves and file splits in a separate commit or pull request from the behavior change.
- **Never force-push**, including to your own branch. Push fixes as new commits. See [AGENTS.md](AGENTS.md#git-rules).
- **Use the write and read terminology** in code, comments and documentation. CI enforces it; see [AGENTS.md](AGENTS.md#terminology).
- **Non-trivial logic comes with a test that can fail.** Break the code on purpose, watch the test go red, then restore it.
- **Comments say why, briefly.** Long rationale goes in `docs/` or the commit message.
- **Every new file starts with the license header**, in the file's comment syntax. `scripts/check-license-headers.sh` lists the few exempt file types.

```
// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0
```

## Pull requests

### Title

Pull request titles and commit messages follow [Conventional Commits](https://www.conventionalcommits.org/): `<type>(<optional scope>): <description>`.

| Type | Use for |
|---|---|
| `feat` | A new feature |
| `fix` | A bug fix |
| `docs` | Documentation only |
| `style` | Formatting or lint fixes with no logic change |
| `refactor` | A code change that neither fixes a bug nor adds a feature |
| `perf` | A performance improvement |
| `test` | Adding or fixing tests |
| `chore` | Build, dependencies or maintenance |
| `ci` | CI workflows and checks |

The scope is optional and names the area, such as `write`, `read`, `dashboard`, `iceberg`, `parquet`, `config` or `deps`. It is lowercase letters, digits and hyphens, and a space follows the colon. Mark a breaking change with `!` before the colon, for example a renamed column, a changed default or a changed endpoint response. Breaking changes get a broader review.

| Title | |
|---|---|
| `fix(read): cancel streamed queries on timeout` | ✅ |
| `feat(write)!: rename the usage_details column` | ✅ breaking |
| `docs: document the REST catalog settings` | ✅ |
| `Add new feature` | ❌ no type |
| `FIX: bug in login` | ❌ type must be lowercase |
| `feat add authentication` | ❌ missing colon |
| `feature: new login system` | ❌ the type is `feat` |

### Description

Start from the [pull request template](.github/PULL_REQUEST_TEMPLATE.md) and fill in every section:

| Section | What goes in it |
|---|---|
| Describe the issue this Pull Request addresses | A linked issue, or the issue described inline. `Closes #123` closes it on merge, and `Issue: #123` keeps it open. Larger features and changes to a design invariant need a linked issue |
| Summary and Changelog | What changed |
| Impact | Who or what the change affects |
| Risk Level | `none`, `low`, `medium` or `high`, with an explanation unless it is `none` |
| Documentation Update | What was updated, or `none` |

The `PR compliance` check validates the title and the description, and verifies that any `#<number>` in the issue section is an existing issue. It runs again when the pull request is edited.

## Code organization

The library has four modules, and `spurdb::server` composes them into the `spurdb` binary:

| Module | Holds |
|---|---|
| `common` | Schema and column types, catalog construction, configuration, telemetry, and CPU and memory sizing |
| `writer` | OTLP decoding, conversion, worker-owned buffers, table and storage writers, and Iceberg commits and maintenance |
| `query_service` | Flight SQL, query validation and the DuckDB engine |
| `dashboard` | The trace explorer's HTTP API and embedded frontend |

`writer` and `query_service` depend on `common` and never on each other. `dashboard` sits above them: it queries through Flight SQL and may import the other modules, and none of them import it. `tests/module_boundaries.rs` checks these boundaries, and tests that use both services live outside the modules.

Only `spurdb::server` is public. See [docs/crate-layout.md](docs/crate-layout.md) for visibility, test-only code and the lint that catches dead code.

## Dependency licenses

A new dependency must carry a license on the allowlist, or CI's `licenses` job and the dashboard build fail. Adding a license to the allowlist is a legal decision: raise it in the issue first, then add it to `deny.toml`, `deny-release.toml` and `about.toml` for Rust, or `dashboard/vite.config.ts` for the dashboard.

Release binaries use the features in `dist-workspace.toml` and must pass `deny-release.toml`, which has no copyleft exceptions. The wheels behind `pip install spurdb` are the same binary, built by `.github/workflows/pip-release.yaml` with the features in `pyproject.toml`; keep the two feature lists identical. The optional development profiler is checked separately under `deny.toml`.

To regenerate the release notices, build the dashboard and run the commands below from the repository root. They install two tools into `~/.cargo/bin` and write `LICENSE.third-party` and `LICENSE.rust-standard-library.html` into the repository root, both of which git ignores:

```bash
bash scripts/licenses/install-tools.sh "$HOME/.cargo/bin"
bash scripts/licenses/test.sh
bash scripts/licenses/release.sh LICENSE.third-party dashboard/dist/THIRD-PARTY-LICENSES.txt
```

Pass target triples after the dashboard notice path to check other release targets. The scripts collect notices for native code, for every linked crate, for DuckDB's bundled sources and for the Rust standard library, and the dashboard build does the same for bundled npm packages. Release CI checks that every binary archive contains these files.

Three cases need a manual step:

- An npm package that ships no license file needs its upstream text in `dashboard/licenses/<name>-<version>.txt`. Code a package copied without its notice needs that notice in `<name>-<version>.embedded.txt`. A `/` in a scoped name becomes `+`. The dashboard build fails on a package with no license text, and on a file there for a version that is no longer bundled.
- CSS imported from an npm package is invisible to the license plugin, so add that package's notice by hand.
- A DuckDB source change fails until the notices under `licenses/duckdb/` are reviewed and updated.
