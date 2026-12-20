---
name: deslopify
description: Pre-commit architecture, boundary, and anti-slop gate required before every commit in Silo, or read-only whole-repo simplification survey when explicitly requested.
---

# Deslopify

## 1. Pre-commit gate (mandatory before every commit)

1. Inspect `git status -sb`, `git diff`, and `git diff --cached`, then read the full surrounding files for every modified boundary (callers, interfaces, SQL queries, wire messages, and tests).
2. Audit every touched file against **all five lenses** below. Fix violations in place—tightening data structures, deleting dead glue, rewriting or removing low-signal tests, and updating [`DESIGN.md`](../../../DESIGN.md) in the same commit whenever a domain contract or boundary is refined.
3. Run `just fmt` and all verification gates in `justfile` applicable to the touched scope (`just build`, `just check`, `just lint`, plus `just check-sql`, `just check-loong`, `just check-funclen`, `just test`, and `e2e` suites when wired; prefix with `nix develop -c` if host tools are absent).
4. **Completion criterion**: every lens below has zero unresolved violations across the staged diff, `just fmt` leaves zero working-tree diff, and every applicable verification command exits `0`.

## 2. Read-only survey (on explicit request)

1. Leave the working tree untouched and create no report files. Inspect `main` (or the caller-specified ref/package) and record the exact short SHA and scope. Check file commit history (`git log -p -S`) before proposing changes to fail-closed syscall or isolation guardrails.
2. Evaluate the scope as a whole against [`DESIGN.md`](../../../DESIGN.md) and **all five lenses** below, tracing each candidate through real call sites and observable tests. Skip cosmetic churn and leave `third_party/` out unless explicitly requested.
3. **Completion criterion**: report ranked findings in conversation—separating suspected correctness/security bugs, internal simplifications, and contract/schema refinements requiring `DESIGN.md` updates—with exact `path:line` symbols, why the change simplifies that layer's role, behavioral/wire/schema impact, and the `just` verification target. An empty list is a valid result.

## Audit lenses (apply every lens to the target scope)

- **Domain & contract fidelity (`DESIGN.md` §2–§3, §5, §7)**:
  - Public objects remain strictly `Image` (node-public, no TTL), `Snapshot` (`namespace`-private full machine state, no TTL, no disk-only or public variant), and `Sandbox` (`namespace`-private, sole TTL holder); `Instance` and `Standby Cache` stay hidden internal carriers (`standby -> active -> releasing` takeover is strictly one-way).
  - Persisted `Sandbox` mutations advance monotonic `revision` (`+1`; unchanged on online `Capture` and daemon hot adoption), honor optional `expected_revision` CAS (`Conflict` on mismatch with zero side effects), and keep `revision` out of offline `Capability` tokens.
  - Cross-`namespace` access collapses to `NotFound`. Outbound policy uses declarative `(allowed_hosts, SealedBlob)` updated host-side via `SetEgress` (empty `allowed_hosts` = air-gapped; zero guest env touch, zero mode enum).
  - Errors crossing `internal/api` map to the 10 canonical categories with explicit 3-state recovery (`Retryable`, `NonRetryable`, `OutcomeUnknown`) and strip secret values, auth headers (`Authorization`/`Cookie`), full upstream URLs/queries, host paths, SQL statements, and stack traces.
- **Trust boundaries & acyclic DAG (`DESIGN.md` §6)**:
  - Enforce `cmd/* -> internal/api -> internal/core -> internal/{store,storage,runtime}` with zero reverse imports and zero lateral imports across `internal/storage`, `internal/runtime`, and `internal/egress`.
  - `internal/core` is the sole `internal/store` reader/writer and never proxies workload or outbound byte streams (`internal/api` bridges `Workload` vsock directly after `core` admission grant).
  - `internal/storage`, `internal/runtime`, and `internal/egress` hold zero persistent state: OCI archive extraction stays isolated in the unprivileged `unpack` subprocess; `runtime` targets Cloud Hypervisor directly (no multi-VMM abstraction, zero virtual NIC/TAP/L3 forwarding, exclusive non-reused leaf `cgroup v2` teardown rather than bare PID kill); `silo-egress` exclusively holds `SealedBlob` and MITM CA private keys in unprivileged memory; `guest` physically isolates `Control` vs. `Workload` vsock portals.
- **Concurrency, crash consistency & fail-closed invariants (`DESIGN.md` §4)**:
  - SQLite write transactions never span external host, VMM, `unpack`, IPC, or guest I/O. Transitions crossing physical side effects persist `(state, pending_op, target_id)` and quota reservations first, rolling back cleanly as `Retryable` before the first irreversible business side effect (including `Standby Cache` eviction) and sealing post-boundary interruptions as `OutcomeUnknown`.
  - `Admission Gate` (`closed | open(instance_id)`) opens only after guest hygiene reset (wall clock, CRNG reseed, hostname, and forced reset of inherited workload sessions & half-open outbound sockets), empty offline `netns`, and `silo-egress` binding succeed, and closes (severing active inbound streams + revoking egress) prior to leaving `running`.
  - `SetEgress` policy narrowing immediately severs non-compliant live outbound flows; synchronous local audit write failure rejects the outbound flow (fail-closed); hard capacity quota returns to the ledger only after physical `released` / file deletion confirmation.
- **Data-first simplicity & zero internal debt**:
  - Dissolve special-case branches and glue code by redesigning state structs and transitions; prune over-broad exports, pass-through wrappers, speculative hooks, and backward-compatibility shims for unpublished internals.
  - Edit SQLite schema and queries at their `internal/store` SQL source and regenerate via `just generate-sql` rather than editing generated `dbgen` code. For `unsafe` and Linux syscall paths (`guest/{init,agent}`, namespaces, `cgroup v2`, mounts, `O_NOFOLLOW`), verify fd ownership (`FD_CLOEXEC`), uid/gid drop ordering, and error confinement.
- **Regression-only tests (anti-slop bar)**:
  - Every test must fail on a real behavioral or invariant regression. Delete or rewrite tests that mirror literals/constants, assert trivial branch wiring, duplicate static type checks, unit-test isolated helper functions without a private invariant, invent throwaway fake daemons before `cmd/silo` + `internal/api` exist, or match non-contractual debug/log strings.
  - Enforce two-tier placement: Go package tests strictly for private invariants / isolated kernel error paths unreachable from black-box flows, Rust `guest/` tests in existing Cargo test directories (`guest/agent/tests/` and crate tests), and real microVM black-box suites in standalone `e2e/` (`e2e/go.mod`) once the daemon is wired.
