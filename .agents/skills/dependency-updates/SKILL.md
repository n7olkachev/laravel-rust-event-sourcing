---
name: dependency-updates
description: >-
  Review and complete a Cargo dependency-update branch by checking crate,
  toolchain, and CI release changes against actual project usage, adapting
  code and Cargo.toml, and verifying with fmt, Clippy, tests, and docs.
  Use for Renovate, Dependabot, or similar update branches, including an
  explicitly named branch.
---

# Dependency Updates

The input is a branch to assess and finish. If none is given, use the current branch only when it is clearly a dependency-update branch; otherwise ask which branch. Follow this repository's README and `.github/workflows/ci.yml` for any code or test changes.

## Establish the update

- Check the current worktree and remote state before switching branches. Fetch the named branch and its target base. Use the main worktree by default; use an isolated worktree if there are staged changes or the user requests one. Unstaged changes alone are not a reason to isolate, but never overwrite or include them in the update. If they prevent a safe branch switch, use an isolated worktree. Work from the fetched branch tip, record the merge base, and inspect the branch diff, including `Cargo.toml`, feature flags, `rust-version` / `edition`, GitHub Actions, CI toolchain and service images, and the local `Cargo.lock`.
- Identify the crates and versions that actually changed, including significant transitive changes. Confirm that `Cargo.toml` requirements and the resolved graph agree (`cargo tree`, `cargo update --dry-run`). Separate dependency updates from unrelated branch changes; do not silently discard either.

## Assess and adapt

- For changed crates that affect this project's code, features, or toolchain, read the official release notes, upgrade guides, and current documentation for the versions crossed. Check breaking changes, deprecations, changed defaults, security or behavior changes, MSRV / feature compatibility, and newly recommended practices. Search the repository for the affected APIs and configuration; prioritize what this project actually uses. State when a release has no relevant impact after checking usage.
- Make required code, config, and test changes. Resolve the graph with Cargo when needed; avoid unrelated version churn or manual `Cargo.lock` edits. Rebuild when a changed crate, toolchain, or CI image requires it. Follow this crate's Cargo commands and CI matrix rather than assuming a different application environment.
- If an update cannot be made functional within the requested scope, document the concrete incompatibility and the smallest viable next step. Do not hide a failing check by reverting the requested update or weakening a test.

## Verify and deliver

- Run targeted checks for changed behavior, then the relevant format, Clippy, tests, and docs. A broad update branch gets the full CI-equivalent suite: format, Clippy on every feature set, core tests, SQLite tests, docs, and the PostgreSQL and MySQL dialect tests when those databases are available. A user request to run a suite is unconditional. Investigate failures against the branch baseline and rerun the failing checks after fixes. Report any check that could not run and why.
- Review the final diff for accidental generated changes. `Cargo.lock` is gitignored; leave it uncommitted. For a request to complete a named update branch, commit and push the resulting fixes to that branch after verification. For a review-only request, leave it unchanged. Check the remote tip before pushing, and never force-push or replace newer remote work without explicit authorization.
- Summarize the updated dependencies, release-note findings relevant to this repository, adaptations made, exact verification results, and remaining risks or blockers.

## `laravel-rust-event-sourcing` execution notes

This repository is a single Rust library crate (`edition = "2024"`, `rust-version` in `Cargo.toml`). Tooling runs through Cargo on the host. Verification follows `.github/workflows/ci.yml`: `cargo fmt`, Clippy, tests, and docs.

For a named update branch, use the main checkout under the rule above. Use a toolchain that satisfies `Cargo.toml` `rust-version` and can build with `edition = "2024"`. CI currently installs `stable` via `dtolnay/rust-toolchain`. When a toolchain update changes the MSRV or edition, keep `Cargo.toml` `rust-version` / `edition` aligned with what CI and local commands actually use.

`Cargo.lock` is a local generated output and is listed in `.gitignore`. Resolve with Cargo when the dependency graph changes (`cargo update` for the crates in scope, or a normal Cargo build/test which refreshes the lockfile). Leave unrelated lockfile churn out of the committed diff, and do not commit `Cargo.lock`. This crate publishes as a library: consumers resolve their own lockfile, so `Cargo.toml` version requirements, default features, and optional features are the committed contract.

`laravel-rust` is declared with `default-features = false`. The crate features `database`, `sqlite`, `postgres`, and `mysql` forward to `laravel-rust` database features. A `laravel-rust` bump can break `laravel::db`, config, container, queue, workflow, console, events, and testing APIs used in `src/`, `database/migrations/`, and `tests/`. Keep `[dependencies]` and `[dev-dependencies]` `laravel-rust` requirements in agreement unless the update intentionally changes that split. Dev-dependencies enable `database-sqlite`.

Feature and test layout:

- `cargo test` runs the default (no `database`) suite: `tests/core_event_sourcing.rs` and doctests.
- `cargo test --features sqlite` also runs `tests/laravel_integration.rs` and `tests/sql_dialects.rs` against in-memory / file SQLite. This is the local DB suite and needs no external database.
- PostgreSQL dialect tests: `DATABASE_URL=postgres://... cargo test --features postgres --test sql_dialects -- --nocapture`. CI uses `postgres:17-alpine` on port 5432.
- MySQL dialect tests: `DATABASE_URL=mysql://... cargo test --features mysql --test sql_dialects -- --nocapture`. CI uses `mysql:8.0` on port 3306.
- `tests/sql_dialects.rs` defaults `DATABASE_URL` to `sqlite::memory:` when unset. Do not treat a sqlite fallback run as PostgreSQL or MySQL coverage.

A dependency update can break tests whose files did not change, so finish a broad update branch with `cargo test` and `cargo test --features sqlite`. Use `--test <name>` or a test filter while iterating on a known failure, then rerun both full suites. When the update touches SQL stores, migrations, `laravel-rust` database features, or CI database images, also run the PostgreSQL and MySQL dialect tests if those services are reachable; otherwise report that they were not run.

Match CI for static checks and docs (`RUSTDOCFLAGS=-D warnings` in CI):

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo clippy --features sqlite --all-targets -- -D warnings
cargo clippy --features postgres --all-targets -- -D warnings
cargo clippy --features mysql --all-targets -- -D warnings
cargo test
cargo test --features sqlite
cargo doc --no-deps
cargo doc --no-deps --features sqlite
```

Crate lints in `Cargo.toml` (`missing_docs`, Clippy `all`, and the extra warn lints) fail CI under `-D warnings`. After a `laravel-rust` or public-API-facing update, re-read README and crate docs snippets that pin dependency versions.

GitHub Actions updates (`actions/checkout`, `dtolnay/rust-toolchain`, `Swatinem/rust-cache`, `postgres` / `mysql` service images) are in scope when they appear on the branch. Keep the workflow commands equivalent to the matrix above.
