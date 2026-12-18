# MicroVM regression suite

Run `just build` and then `just e2e` from the repository root. The suite launches the three binaries under `bin/` and boots Cloud Hypervisor on KVM. Missing prerequisites fail the test.

Use a Linux account with access to `/dev/kvm`, delegated cgroup v2 CPU, memory and PID controllers, subordinate UID and GID ranges, and permission to create user, mount, PID and network namespaces. The test needs `unshare` with `--map-auto`, `newuidmap`, `newgidmap`, `ip`, `mount`, `mkfs.ext4`, Go and a disk-backed `/tmp` with POSIX ACLs. The VMM and proxy use distinct groups. Keep capture output on disk because a full memory image on tmpfs can exhaust the VMM cgroup during a second snapshot.

| Variable | Default under the repository root | Input |
| --- | --- | --- |
| `SILO_E2E_MATERIALS` | `build/materials` | `bzImage`, the pinned static `cloud-hypervisor` v55.0 executable and `cloud-hypervisor.json` build receipt |
| `SILO_E2E_GUEST` | `build/guest` | Current `initramfs` and static `sandbox-agent` from `just guest` or `just package-guest` |
| `SILO_E2E_BASE` | `build/oci-layout` | Local single-manifest OCI layout with a complete Debian systemd root filesystem in the first uncompressed tar layer |
| `SILO_E2E_CGROUP` | The current user's `user@UID.service` cgroup | Writable delegated parent for a temporary subtree |

Use absolute paths for overrides. The suite rebuilds a two-layer OCI layout with the current guest binaries, systemd unit and a static workload executable. Only the first layer of the base layout is used. The local HTTPS origin runs in a private network namespace with no external route. The test fills a separate 64 KiB audit filesystem to verify that a failed synchronous write prevents an upstream connection. It then frees space and verifies that proxying resumes.

A local TLS registry serves a multi-platform index with an attestation and two zstd layers. The suite checks credential rotation, redirect isolation, private address policy and slow transfers. It moves a tag before a second Create and checks that the request reuses a standby VMM without contacting the registry. An explicit admin import then refreshes the tag while retaining the original sandbox and both sealed layers. The remaining lifecycle tests boot from a local `.tar.zst` archive of the same guest.

The suite also forks running and sleeping guests and checks memory, disk, shell and identity isolation. It needs write access to `cgroup.freeze` in its temporary subtree. During an in-flight capture it freezes the VMM, sends SIGKILL to the daemon, thaws the VMM and restarts the daemon against the same database. The test verifies the original VMM PID, guest access, outbound credentials and the interrupted request's target ID. It then checks lease expiration, standby takeover and eviction under CPU pressure.
