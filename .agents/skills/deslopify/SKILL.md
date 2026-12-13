---
name: deslopify
description: Run a read-only simplification survey of Silo (control plane, host effects, Rust guest, CLI/SDK, tests, scripts), or implement findings selected from a previous round.
---

# Deslopify

## Survey

Default to a read-only survey for simplification requests (including "look for another round"): leave the working tree untouched and create no report files. Inspect the latest `main` commit (fetching when remote access is available) or the caller-specified target, reading the target tree via git without switching branches when it differs from the current checkout, and record the exact inspected short SHA. Check recent commits, relevant open PRs when accessible, `WORKAROUND.md` (for intentional workarounds and tracked items), and any review decisions the user supplied before reviving a proposal. Look beyond the last round's packages when the evidence points elsewhere. Leave `third_party/` out of routine cleanup unless explicitly requested; evaluate vendored changes separately against their upstream provenance (`UPSTREAM.md`).

Step back from the local history that produced the code and read the codebase as a whole against the architecture and domain contracts indexed in `docs/README.md` (starting with `docs/architecture.md`, `docs/sandbox-architecture.md`, and `docs/engine-integration.md`). Incremental fixes often leave behind patchwork states, redundant glue, or shortsighted abstractions that only look awkward from a global view. Aim for a cleaner mental model and less accidental complexity, matching what "simpler" means to each layer's role:

- **Control plane (`internal/` outside `internal/host/` and `internal/api/`)**: tight resource state machines, strict single-writer `WriteTx` vs. external-I/O separation, acyclic package DAG, consumer-owned minimal ports, minimal exported surface, and single-object failure isolation (`quarantined`).
- **Host effects & OS boundary (`internal/host/`, `internal/fsx/`, `internal/unixsock/`)**: stateless, explicit host effects (no DB access, no hidden retry/recovery loops), fail-closed identity and confinement checks, and lean clone/restore hot paths.
- **Rust guest & wire boundary (`guest/{init,agent}`, `protocol/`)**: minimal static musl attack surface, strict Control (`2046`) vs. Workload (`2048`) portal isolation, bounded framing/IO, and explicit `unsafe`/syscall invariants.
- **API, CLI & SDK (`internal/api/`, `cmd/{silo,siloctl}`, `sdk/`, `types/`)**: thin transport/argument translation with `types.APIError` built only at the API boundary, strict config/request validation, and clear idempotency/retry contracts.
- **Tests, fakes, harnesses & scripts (`*_test.go`, `test/`, `scripts/`)**: self-evident behavioral oracles, deterministic coordination, explicit fault injection without mirroring helper internals, and fail-fast prerequisite checks.

Both targeted cleanups and deeper redesigns are in scope when they remove real friction or reveal a stronger underlying invariant. Unify code around shared intent rather than superficial likeness, trace each candidate through real callers and observable tests, and skip purely cosmetic churn. Treat `*/internal/dbgen/` as generated output; propose SQL changes at the source (`internal/migration/`, `*/queries.sql`, `sqlc.yaml`).

Useful starting lenses (not an exhaustive checklist):

- Look for cleaner state representations, lifecycle transitions, or cross-package boundaries that dissolve whole classes of glue code or edge cases — including abstraction slop across `sandboxes`/`vms`/`snapshots`/`images`, duplicated cleanup/reconcile paths, over-broad exports, or speculative compatibility branches for unreleased internals. Check package dependencies against the acyclic DAG in `docs/architecture.md` and keep `internal/host/` free of control-plane state.
- Trace concurrency, lock ordering, and recovery invariants across `store.WithWriteTx`/`sqlite.Database.WriteTx`, `sandbox.Locks`, `syncx.KeyedLocks`, `syncx.Lifetime`, `SnapshotPins`, and dataplane `Connections`/`config_revision`/`fenced` gates. Confirm long-running host or guest I/O never holds `WriteTx`, `errs.StatusUncertain` / `errs.StatusTemporary` observations preserve live state, and state writes precede external effects (tombstone-first `deleting`, `creating`/`capturing`/`importing` before side effects, `fenced=1` before `configure` teardown).
- Inspect the commit history of the exact file and symbol before simplifying any fail-closed guardrail in `internal/host/`, `internal/egress/`, `internal/store/credential/`, or `guest/` so security invariants are preserved rather than stripped as boilerplate: PID/`start_time`/cgroup/`/proc/PID/maps` COW verification, controlled-root `O_NOFOLLOW`/symlink-free deletion, `none`/`proxy`/`direct` NIC-off-first transitions, secret confinement to `credentials/secrets/` (never SQLite, backups, or guest), and Control vs. Workload isolation.
- For `unsafe` and Linux syscall wrappers (`guest/init`, `guest/agent`, `internal/fsx`, `internal/host/{storage,net}`), trace fd ownership (`OwnedFd`/`FD_CLOEXEC`), credential/group switching (`setfsuid`/`setfsgid`/`setgroups`), signal/process-group reaping, and ioctl/struct layouts against commit history before simplifying.
- Read APIs, CLI commands, and internal helpers from the caller's perspective, watching for hidden state transitions, leaking diagnostics (keep `errs.InvalidInput` for caller-facing validation), or wire/retry drift across `internal/api/`, `sdk/`, `types/`, `protocol/`, and `guest/agent/`.
- In tests, harnesses, and scripts, check what fixtures keep alive or clean up, whether assertions verify real observable behavior rather than mirroring private helpers, and whether `test/fake` / `test/harness` still reflect production invariants.

Open the report in the conversation with the inspected short SHA, scope, and any round-specific focus or constraints. Rank the worthwhile findings, separating straightforward internal simplifications from broader design, wire/API, or schema proposals. For each, give:

- current code and real call sites (exact file paths, line ranges, symbols, and relevant commits, PRs, or `WORKAROUND.md` entries),
- why the change helps given that code's role (state/lock/recovery clarity in control plane, fail-closed simplicity or hot-path cost in `internal/host/`, minimal syscall/portal surface in `guest/`, or oracle clarity in tests/scripts),
- proposed simplification or redesign,
- any public API, CLI, wire protocol, schema, or behavior impact,
- the exact behavior or verification target (`just` recipe or test) that distinguishes a correct change.

Surface suspected correctness or security bugs separately and label what has and has not been verified. An empty or short list is a valid result. End the survey after reporting it.

## Implement selected findings

When the user selects items to implement, carry those items and their review constraints forward. Use one reviewable commit per item in one PR by default, following the user's direction on separate PRs or local branch delivery. Confirm a suspected bug with a focused regression test before presenting it as a fix.

Follow the repository workflow in `justfile`, `scripts/README.md`, and `docs/README.md` (running inside `nix develop` when host tools are missing):

- **Codegen, style & docs**: regenerate `sqlc` bindings with `just generate-sql` whenever `internal/migration/`, `*/queries.sql`, or `sqlc.yaml` changes; keep formatting, lints, and complexity budgets green (`just fmt`, `just check`, `just lint`, `just check-sql`, `just check-loong`, `just check-funclen`); update contract docs in `docs/` or component `README.md` only when an observable contract changes.
- **Verification by boundary**:
  - Core Go & Rust changes: `just test` and `just test-race`.
  - Cross-process daemon, CLI, or guest protocol changes: `just integration` (and `just guest` when static musl guest binaries or packaging change).
  - Native EROFS/umoci or Btrfs COW/subvolume/doctor changes: `just test-native` (`SANDBOX_REQUIRE_EROFS_TESTS=1`) and `just test-btrfs`.
  - Kernel/namespace or KVM boundary changes: `just kernel-capture-isolation`, `just kernel-host-policy`, or `just e2e-guest-image` / `just e2e-runtime` when required privileges and materials are present.
  - Hot-path or allocation claims: compare immediately before and after the relevant commit with the same target, toolchain, flags, and workload.

Record exact commands run, PASS/FAIL/SKIP or BLOCKED status (explicitly noting missing tools, privileges, or materials), and any measurements with their limits. Return the commit list (and PR link if opened) alongside validation results for review.
