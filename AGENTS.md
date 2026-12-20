# Silo Agent Instructions

## Source of Truth & Conflict Arbitration
- [`DESIGN.md`](DESIGN.md) is the single authoritative contract for Silo's domain model, state transitions, invariants, trust domains, and error recovery. Read [`DESIGN.md`](DESIGN.md) before changing domain logic, SQLite schemas, wire protocols, or package boundaries.
- **Conflict arbitration**: whenever code, task descriptions, tracking issues, or legacy files diverge from `DESIGN.md`, `DESIGN.md` wins. When implementation uncovers a cleaner data representation or sharper boundary, update `DESIGN.md` in the same commit.
- **Zero internal compatibility**: unpublished internal packages, SQLite schemas, and internal protocols carry no backward-compatibility obligation. Replace superseded structures directly and delete adapters, shims, and dead flags.

## Architecture & Always-Green Baseline
- **Package DAG**: `cmd/* -> internal/api -> internal/core -> internal/{store,storage,runtime}`. Only `internal/core` imports `internal/store`, and `internal/core` never proxies workload or outbound byte streams (`internal/api` bridges `Workload` vsock streams directly after `core` admission grant). `internal/storage`, `internal/runtime`, and `internal/egress` hold zero persistent state (no `store` imports) and never import one another.
- **SQLite & vendored code**: `internal/store` is the sole home of SQLite migrations, queries, and `sqlc` output (`just generate-sql`; never hand-edit generated `dbgen` files). Leave `third_party/` untouched unless explicitly in scope.
- **Always-green baseline**: every commit keeps compilation and static gates green (`just build`, `just check`, `just lint`, `just check-sql`, `just check-loong`, `just check-funclen`; wrap commands in `nix develop -c` when host tools are missing). Unimplemented target packages use minimal compilable stubs (`panic("unimplemented")` / `todo!()`) so cross-module changes never break builds.

## Phased Testing & Regression Bar
- **Regression bar**: design tests as software where every test guards a real behavioral or invariant regression. Assert observable behavior and state invariants—never mirror literals or constants, assert trivial branch wiring, restate static type checks, unit-test isolated helper functions without a private domain invariant, or couple to non-contractual debug/log wording.
- **Before `cmd/silo` and `internal/api` are wired end-to-end**: keep top-level `e2e/` empty (never build throwaway fake daemons); write Go package tests only for private invariants or isolated kernel error branches unreachable from black-box flows; keep Rust `guest/` tests in existing Cargo test locations (`guest/agent/tests/` and crate tests) aligned to current wire contracts.
- **Once `cmd/silo` and `internal/api` are wired**: place real microVM black-box lifecycle, OCC `expected_revision`, crash-recovery, and pure-vsock egress regression suites in the standalone `e2e/` Go module (`e2e/go.mod`), keeping test-only dependencies out of root `go.mod`.

## Engineering Style & Pre-Commit Gate
- Eliminate special cases by tightening data structures and state representations before adding conditional code paths.
- Write comments and documentation from the author's perspective (`we` / `our` or passive voice), explaining invariants and non-obvious design reasons rather than restating surrounding code.
- Follow `git log` commit conventions (`docs: ...` or `type(scope): ...`) and never push to remotes unless explicitly requested.
- **Pre-commit gate**: run the [`deslopify`](.agents/skills/deslopify/SKILL.md) pre-commit gate and `just fmt` before every commit.
