# Guest image contract

The workspace crates are `guest/agent` (`sandbox-agent`) and `guest/init` (`sandbox-init`). Both are native Linux Rust binaries, with no shell/tool subprocesses used for initialization, entropy, clock, mounts, hostname, PTYs or proxy bridging. The agent speaks the length-prefixed JSON+binary wire format defined in `protocol/README.md` with no Protobuf or SQLite dependency. Its only intentional child programs are tenant commands and persistent `/bin/sh` sessions.

## Build and installation

For x86_64 static images:

```
cargo build --release --target x86_64-unknown-linux-musl -p sandbox-agent -p sandbox-init
```

Use the matching aarch64 musl target for aarch64. Install the target's Rust stdlib and a suitable musl linker/toolchain first. Neither crate depends on OpenSSL, libsystemd, SQLite, or protoc. The normal host-target test build does not itself prove a static musl artifact was built. `just guest` / `scripts/package-guest.sh` rejects both dynamic interpreters and shared-library dependencies before installing either binary and creates a reproducible root-owned `newc` initramfs containing only `/init`. See the [project README](../README.md#build-and-local-verification) for general build tools.

Install `sandbox-init` as executable `/init` in the initramfs. It must run as PID 1. The final OCI root must contain:

- `/usr/lib/systemd/systemd`, `/bin/sh`, libc/runtime files required by tenant programs.
- Executable `/usr/local/libexec/sandbox-agent`.
- `guest/systemd/sandbox-agent.service` installed to `/etc/systemd/system/`, enabled by `/etc/systemd/system/sysinit.target.wants/sandbox-agent.service`.
- A workload user/group with UID/GID 1000 and writable `/home/sandbox`, `/tmp`, and application working directories. Other IDs can be passed with agent `--uid/--gid`; zero is rejected.
- Real directories `/dev`, `/proc`, `/sys`, `/run`, `/etc`; a regular `/etc/resolv.conf` when DNS boot configuration is supplied. `/etc/machine-id` must be a replaceable regular directory entry, not a bind mount. Prefer `/var/lib/dbus/machine-id` symlinked to `/etc/machine-id`.

The unit starts before sysinit without network-online dependencies and declares `Delegate=yes` so `sandbox-agent` owns its delegated cgroup v2 subtree. At startup (before binding vsock listeners), the agent verifies cgroup v2 (`CGROUP2_SUPER_MAGIC`), creates sibling `agent/` and `workload/` sub-cgroups (`0755` explicit chmod to override `UMask=0077`), migrates its own PID into `agent/cgroup.procs`, pre-opens `O_CLOEXEC` descriptors for `workload/cgroup.procs`, `workload/cgroup.freeze`, and `workload/cgroup.events` (watched via `inotify`), and reconciles its in-memory `WorkloadLatch` against the kernel's current `workload/cgroup.freeze` / `cgroup.events` state (so an agent restart while frozen immediately reports `frozen=true` and keeps Workload 2048 gated until host `thaw(reclaim=true)`). `--cgroup-root` optionally overrides the discovered unit cgroup path for tests.

It runs the agent as root for system cooperation, while every tenant command, PTY, and persistent `/bin/sh` session acquires a `SpawnBarrier` read guard and writes `"0\n"` to the pre-opened `workload/cgroup.procs` descriptor inside `pre_exec` before dropping UID/GID/groups and enabling `PR_SET_NO_NEW_PRIVS`. Do not add private network namespaces to this service: forwarded application ports and localhost proxy listeners must share the guest's loopback namespace. Workload processes and `setsid()` descendants remain confined to `workload/` (and UID 1000 receives `EACCES` on cgroup control files) so cgroup freeze/thaw and VM/service shutdown cover the entire workload tree. The unit's process/memory/file-descriptor caps are deployment defaults; size them for the image's workload.

## Kernel and block roles

Build the early-boot drivers into the kernel, or otherwise make them available without external helpers: devtmpfs, procfs, sysfs, tmpfs, virtio transport/PCI, virtio block/net/vsock, EROFS (including the fsmeta device-table features used by the image builder), ext4, OverlayFS, kernel IP autoconfiguration, UNIX sockets, PTYs/devpts, pidfd, entropy and clock syscalls. The full image/systemd boot must provide devpts, including `/dev/ptmx`; PTY creation explicitly fails if unavailable. aarch64 CH boot must enable ACPI/VMGenID as required by the engine contract.

Stable virtio block serial roles:

| Role | Default serial | Access/filesystem |
|---|---|---|
| Combined lower | `sandbox-root` | Read-only EROFS fsmeta |
| Writable upper/work backing | `sandbox-write` | Read-write ext4 |
| Optional EROFS table backends | Explicit ordered serials | Read-only EROFS data devices |

Init polls `/sys/block/*/serial`, checks expected identities, duplicate/unexpected serials, and each role's `/sys/block/*/ro` flag. It never infers roles from vdX order. Missing devices time out; an identity mismatch fails immediately. Loop/RAM devices without serial attributes are ignored. Serial-bearing devices with empty identities are rejected. All serials must be unique, ASCII alphanumeric/hyphen/underscore, <=20 bytes. At most 16 EROFS data backends are accepted.

Kernel parameters:

```
sandbox.lower_serial=sandbox-root
sandbox.upper_serial=sandbox-write
sandbox.data_serials=sandbox-data-0000,sandbox-data-0001
sandbox.device_timeout_ms=10000
sandbox.dns=1.1.1.1,8.8.8.8
```

Data serials are optional and map to repeated EROFS `device=/dev/...` mount options **in exactly that order**. The engine/image builder must ensure the fsmeta device-table order and mapped data bytes agree; init does not construct a linear mapping or rewrite EROFS metadata. With a single flattened lower, omit data_serials. The kernel's `ip=` parameter supplied by engine configures the fixed guest IP/prefix/default route; init does not use DHCP or alter captured guest network state during restore. DNS accepts IPv4 literals only. NIC MTU/queue compatibility remains an engine/image contract.

## Root handoff

Init mounts devtmpfs, proc, sysfs and tmpfs `/run`, discovers block identities, mounts lower at `/run/sandbox-boot/lower` and ext4 at `/run/sandbox-boot/writable`, and creates upper/work on that same ext4. Overlay mounts at `/newroot`. It enables loopback through native socket ioctls, writes the configured resolver file, then moves `/dev`, `/proc`, `/sys` and `/run` into the new root, carrying the nested lower/writable mounts with `/run`.

Before handoff it verifies PID 1 and that the old root is initramfs tmpfs/ramfs, checks the new root is a separate filesystem, removes old initramfs contents without crossing mount-device boundaries, moves the new root onto `/`, chroots into that mount, and execs `/usr/lib/systemd/systemd --system` as PID 1. This releases the old initramfs contents and preserves OverlayFS backing mounts, rather than leaving a chroot-only boot. Any failed syscall or missing prerequisite prints a serial diagnostic and exits PID 1, causing a kernel failure; there is no success fallback.

Memory restore resumes the captured kernel, mounts, systemd and agent directly while `workload/` remains kernel-frozen (`cgroup.freeze == 1`); it does not execute init again. The host reconnects on Control 2046 to verify `features` contains `"workload_freezer"` and `frozen=true` on `ping`, perform `reseed`, post-dial `clock_sync`, and `activate(keep_frozen=true)`, bind host egress/network policy, and only then issue `thaw(reclaim=true)` and verify Workload 2048 `info` (`active && !quiesced && !frozen`) before exposing Workload 2048. See `protocol/README.md` for exact framing, methods and control/workload boundary.

## Error diagnostics

Init errors retain operation/target context and compile-time caller locations (`file:line:column`) through `InitError`. Mount failures identify source, target, filesystem, flags and data; discovery identifies serials and sysfs paths; root handoff and loopback failures identify the failed action.

The agent library uses `Error` with a flat `ErrorCode`, typed diagnostic frames and optional result params. `#[track_caller]` captures static locations without collecting a backtrace. `ResultContext::or_context` preserves classification; `map_code` explicitly assigns a boundary's category. Context closures format only on error. Argument validation defaults to `invalid`; runtime and admission checks name their category, and standard I/O failures retain their actionable kind or fall back to `internal`.

All RPC failures pass through the same failure-frame encoder. The exact codes are defined in the [structured-failure protocol](../protocol/README.md#structured-failures). Messages carry method and permitted target identifiers, not command text or environment values. Locations and wording may change with source edits; callers branch on `error_code`, not message text.

## Filesystem RPC constraints

`fs_read` operates on regular files only. It opens the target with `O_NONBLOCK` and verifies the type on the acquired descriptor itself, so a writer-less FIFO is rejected promptly instead of stalling a workload RPC slot inside an uninterruptible `open`. Devices, sockets and directories are likewise rejected on the acquired descriptor. `fs_read` follows symlinks that resolve to a regular file; `fs_write` writes to a same-directory temp file, fsyncs, and replaces the target entry by rename without following a final symlink. This guarantee covers nonblocking FIFO admission plus same-FD rejection of other acquired non-regular descriptors only: a device driver's `open` may ignore `O_NONBLOCK`, and a stuck storage device can still hold a slot until the kernel returns.

## Validation limits

Unit and Unix-fixture tests exercise framing, dispatch, subprocesses, actual shell/PTY state, atomic file rollback, FIFO nonblocking rejection, TCP half-close, `WorkloadLatch`/`SpawnBarrier` state machine transitions, and sysfs fixtures. Real kernel cgroup v2 tests (`guest/agent/tests/cgroup_v2.rs`, run under `systemd-run --user --scope -p Delegate=yes`) exercise real `agent/`+`workload/` confinement, `setsid()` descendants, nested self-frozen subgroups, restart readback while frozen, and 32-way `SpawnBarrier` stress. `just e2e-guest-image` boots the static musl guest with the pinned Cloud Hypervisor and matching kernel. It covers mount migration, switch_root/systemd, EROFS external-device mappings, AF_VSOCK, cgroup v2 freezer topology/EACCES, `prepare_template` pipe drain, and `freeze` -> `vm.pause` -> COW restore -> `quiesced` gating -> `thaw(reclaim=true)` across clone and resnapshot recovery. Before agent startup, a root precheck confirms that raw reads succeed and the kernel rejects writes to each readonly root/data block device. `just e2e-runtime` exercises Silo's launcher, VM adoption, warm pool frozen residency, and sandbox lifecycle. See [runner inputs](../scripts/README.md).

Additional current limits: command/session/PTY execution has no guest-side durable deduplication (control-plane idempotency is enforced on the host); ordinary process logs are bounded memory only; a job that creates a new session/process group can escape per-RPC process-group cleanup until systemd/VM shutdown; session commands must preserve reserved completion fd 3 and may disrupt their own shell; directory sync is left to upper layers (for example streaming `tar` over `exec`); the certificate bridge depends on application proxy/trust-env support; machine-id changes do not refresh application caches or user-space RNGs. The host must treat guest replies as cooperation rather than proof of guest trust.
