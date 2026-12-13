# Direct network policy contract

Silo owns desired policy, activation state, and teardown responsibility. `internal/host` defines the frozen `host.Resource` contract while `internal/host/ch` and `internal/host/net` perform explicit `SetNetworkEnabled`, `InstallNetworkPolicy`, and `VerifyNetworkPolicy` effects. Per-VM lifecycle work is serialized by `vmLocks`, and per-sandbox configuration and data admission are serialized by `lifecycleLocks` and `configLocks` (`internal/sandbox/locks.go`). Long host effects run outside SQLite write transactions. There is no public engine network operation API.

## Policy and packet limits

The resource policy shape remains:

```json
{"version":1,"allowed_cidrs":["1.1.1.1/32","8.8.8.0/24"],"max_connections":256}
```

Version is 1. The resource policy requires an explicit connection count 1..65535 and at most 256 canonical IPv4 CIDRs. Silo normalizes the business default to 256. Empty/null CIDRs deny all. Explicit `0.0.0.0/0` permits public destinations subject to mandatory reserved denial. Duplicate, noncanonical, IPv6 and wholly private/reserved/metadata prefixes fail. Broader prefixes cannot override denied ranges; this implementation has no private-network exemption.

Mandatory denial covers unspecified/this-network, RFC1918, CGNAT, loopback, link-local/cloud metadata, IETF protocol assignments, documentation, 6to4 relay, benchmarking, multicast, reserved/broadcast space and Azure `168.63.129.16`. Only IPv4 TCP/UDP/ICMP outbound flows and tracked replies are admitted. Reply rules check the original destination under the current policy, so old conntrack does not bypass narrower replacement. IPv6 forwarding and VMM-originated IP sockets are blocked; namespace loopback/vsock are independent.

`allowed_hosts` must be empty in direct mode. Silo rejects hostname constraints and host-only secret/injection before installation; it never silently drops names or resolves them once into CIDRs. Direct does not enforce TLS/HTTP identity or inject L7 credentials. Use proxy for those requirements.

The namespace-local nft `ct count` budget is shared across outbound/reply traffic and all destinations. It counts TCP/UDP/ICMP flows under kernel lifetime rules, not requests, FDs or guest sockets. Completed TCP can leave the count before conntrack expiration; close does not promise an immediate free slot. Both directions enforce the same count after replacement. Host deployment separately provides bandwidth, packet-rate and conntrack allocation quotas; forward filtering does not bound allocations before the hook.

## Silo activation and teardown

`proxy.Manager` (`internal/egress/proxy/proxy.go`) is the single in-process source of truth for active host egress bindings (including revision and vsock path), while `internal/sandbox` owns both activation-time host egress integrations (`proxy_sockets.go` for proxy socket handoff and `directPolicyHandle` in `activation.go` for direct verification/teardown). Persisted direct policy state lives on `vms` (`network_mode`, `network_policy`) and `sandboxes` (`settings`, `config_revision`, `fenced`).

Silo activates a VM in the following order in `Service.activateVM` (`internal/sandbox/activation.go`):

1. Bring and keep every effective VM interface down (`SetNetworkEnabled(ctx, resource, false)`).
2. In `direct` mode, install and verify the frozen IPv4 policy (`InstallNetworkPolicy`, `VerifyNetworkPolicy`) while links are down; when leaving `direct` mode, revoke prior direct rules (`InstallNetworkPolicy(ctx, resource, nil)`).
3. Activate guest identity, environment (placeholders only), and network mode through Control 2046, then confirm Workload 2048 readiness via `Info`.
4. Revoke any prior egress binding and call `egress.Bind` with the candidate `ActiveRevision` and `DirectPolicy` handle (which verifies the installed rules on that exact candidate VM via `Verify` and registers `Teardown`).
5. Enable the direct NIC (`SetNetworkEnabled(ctx, resource, true)`) only after policy verification, guest activation, and egress bind succeed; if enabling fails, revoke the egress binding.

`directPolicyHandle` verifies the policy already installed on the candidate VM (`Verify`) and binds teardown (`Teardown`) to that exact `host.Resource`. When revoked, teardown inspects the instance and, if still alive, brings the NIC down and installs a nil (deny-all) policy.

New cold/restore/clone instances start off with no inherited policy. Installing an identical policy is a verified no-op only while all effective links remain off. Replacement/revocation refuses effective active interfaces; it does not silently shut them down to satisfy the precondition. Nil policy installs deny-all.

`Configure` (`internal/sandbox/configure.go`) holds the sandbox's lifecycle and configuration locks, commits `fenced=1`, closes tracked data connections, and revokes the old egress binding before re-running `activateVM`, updating `vms` network metadata, and clearing the fence while incrementing `config_revision`. Any networking, guest, binding, or SQL failure leaves `fenced=1` blocking data admission; automatic rebind never clears an explicit fence.

During VM retirement (`cleanupVM` in `internal/sandbox/vm.go`), Silo inspects the instance under its VM lock, disables the NIC, revokes direct policy (`InstallNetworkPolicy(ctx, resource, nil)`), stops the VMM, and removes runtime resources. Uncertain host inspection (`errs.StatusUncertain`) stops cleanup without deleting files or the `deleting` tombstone so GC retries safely.

Final data admission (`dataplane.Plane.admit` / `verifyDirectNetwork` in `internal/dataplane/`) checks both the persisted `vms.network_mode`/`vms.network_policy` record and the live kernel ruleset via `VerifyNetworkPolicy` against the current settings generation, and schedules a background `Rebind` on mismatch.

## Kernel identity and restart

`internal/host/net` manipulates per-VM network namespaces, veth/TAP devices, routes, host `inet sandbox_engine` admission sets, `ip engine_vm` NAT, and `inet engine_policy` filters directly over Linux netlink (`vishvananda/netlink`, `google/nftables`, and raw `mdlayher/netlink`), without shelling out to `ip`, `nft`, or `sysctl`. It replaces only the owned `inet engine_policy` table in one atomic netlink batch transaction, preserving NAT and other tables. That retained kernel table name is a resource identity, not an independent engine control plane. Its fsynced receipt binds policy, instance, namespace token/inode and a canonical SHA-256 hash of the full raw netlink ruleset dump (tables, chains, sets, set elements, and raw rule expression bytes in evaluation order, excluding only kernel handles/use-counts so unknown expression types are never silently dropped). Interrupted installation cannot authorize delivery before the matching Silo step commits.

Inspection verifies namespace inode/token, link ownership aliases, veth pairing, effective UP state and actual rules. Missing/mismatched receipt, unverified instance or rules tampering triggers a shutdown attempt and blocks admission. Query error is never trusted absence. Reconciliation can preserve a still-valid live binding; it does not manufacture historical witnesses or authorize stale policies. Full address/route/MAC/MTU inspection remains outside the current proof, as documented in [host deployment](../deploy/host/README.md).

Host root and tools are trusted. There is no continuous kernel watcher that instantly disables links when another administrator edits rules; activation, data admission and reconciliation detect mismatches. Policy never attests external host firewall or allocation quotas.

## Validation boundary

`just kernel-host-policy` exercises real nft/NAT/TCP in fresh user/network/mount/PID namespaces: public allow/deny, mandatory private/metadata denial under `/0`, revocation, stale instance and tampered-rule shutdown. A two-flow budget holds connections to two public targets and rejects a third handshake. The fixture proves target reachability and substitutes a veth for packet injection after real TAP preparation.

`just e2e-runtime` sends traffic from the guest over virtio/TAP (checking direct policy and SNAT for source, fork, and resumed VMs) as well as over vsock proxy (checking MITM secret injection, response redaction, host allowlist denial, audit logging, and live revocation). Bandwidth, conntrack and storage budgets require verification on each deployment. See [historical test results](verification-history.md) for earlier runs.
