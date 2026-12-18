# Single-host deployment

Use a Linux host with KVM, cgroup v2 (`cpu`, `memory`, `pids`), Landlock ABI 3 or newer, `openat2`, POSIX ACLs and `mkfs.ext4` on the service search path. The root daemon creates namespaces and starts the VMM directly in a per-instance cgroup. Keep `/sys/fs/cgroup/silo` outside the service cgroup so a daemon restart can adopt live guests.

## Accounts and storage

Provision three distinct, locked system accounts without login shells or supplementary groups. The numeric IDs in `silo.example.json` are examples. Replace them with the host's actual IDs before starting the services.

| Account | Primary group | Access |
| --- | --- | --- |
| `silo-vmm` | `kvm` | Read/write `/dev/kvm` and the assigned jail mounts. Set `vmm_gid` to the device group ID. |
| `silo-unpack` | `silo-unpack` | Read the supplied OCI input and write to a private staging directory. The daemon starts the worker in an empty network namespace and Landlock denies access to host devices and the database. |
| `silo-egress` | `silo-egress` | Own the proxy keys, audit log and control socket. Set `egress_gid` to this group ID. Keep the account out of `kvm`. |

Keep `/var/lib/silo` private to root. Place `/var/lib/silo-run` on disk, outside that tree. During capture Cloud Hypervisor writes a full RAM image here. On tmpfs those pages count against the VMM's `memory.max` and can trigger an OOM kill. Budget temporary disk space for concurrent captures in addition to the configured capacity.

The proxy group can traverse the run directory but cannot list it. The daemon adds a write/search ACL for that group on each instance's sticky `io` directory. Setgid assigns the VMM group to new listeners. Mode `0660` lets the VMM connect to these sockets, while `/run/silo-egress` mode `0700` protects the control socket. The admin directory permits traversal for `admin_allowed_uids`. The daemon verifies each local admin's UID via `SO_PEERCRED`.

## Remote OCI registries

The optional `registry` block governs remote OCI image pulls for both UDS `ImportImage` (always enabled for local administrators) and `CreateSandbox` on-demand pulls (`allow_create_pull`, disabled by default).

- Use `allowed_registries` to restrict pulls to canonical registry hosts or repository prefixes (for example `"docker.io/library"` or `"ghcr.io/org"`).
- Remote pulls enforce public HTTPS and block loopback, link-local, cloud metadata, and private IP ranges after DNS resolution. To reach a self-hosted private registry, explicitly list its exact `host[:port]` in `allowed_private_registries` and its network prefix in `allowed_private_cidrs` (plus `allow_insecure_http_registries` only if plain HTTP is required).
- To authenticate against private registries, set `registry.auth_file` to an absolute path pointing to a Docker `config.json` or OCI `auth.json` file. Keep `auth_file` a regular file (never a symlink) owned by root with mode `0400` or `0600` and no POSIX access ACLs so `silo-unpack`, `silo-egress`, and `silo-vmm` cannot read it; the daemon refuses to start if permissions are broader. Credentials are matched strictly by exact host and stripped on cross-host redirects.
- Tune `max_concurrent_pulls`, `max_concurrent_pulls_per_namespace`, `pull_timeout`, `stall_window`, `stall_min_bytes`, `max_metadata_bytes`, and `max_compressed_pull_bytes` to bound concurrent pulls and slow-drip transfers.

## Installation

1. Install `silo`, `silo-egress` and `siloctl` in `/usr/local/bin`. Run `deploy/host/fetch-cloud-hypervisor.sh /usr/local/libexec/silo` to install the pinned static executable and its verified build receipt.
2. Copy `silo.example.json` to `/etc/silo/config.json`. Set the IDs, capacity and trust keys. Replace the example key with each issuer's key ID and standard Base64 encoding of its 32-byte Ed25519 public key. Keep signing keys off the node. Duration fields take integer nanoseconds. Keep the listener on loopback unless an authenticated transport protects the connection.
3. Install `silo-tmpfiles.conf` under `/etc/tmpfiles.d/` and run `systemd-tmpfiles --create /etc/tmpfiles.d/silo-tmpfiles.conf` after creating the accounts and mounting storage. The proxy needs the run directory in place before systemd sets up its filesystem protections.
4. Install the three `.service` files under `/etc/systemd/system/`, run `systemctl daemon-reload` and `systemctl enable --now silo.service`. Check `systemctl status silo-cgroup silo-egress silo` and `curl --fail http://127.0.0.1:8080/healthz`.

Preserve the proxy key directory across restarts. After an independent proxy failure, restart the daemon once the proxy is ready so startup reconciliation restores live bindings. Monitor free space on the audit volume. An audit write failure blocks outbound requests before dialing.
