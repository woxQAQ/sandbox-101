# Host egress portals

`github.com/woxQAQ/silo/internal/egress/proxy` implements the host egress adapter for `internal/egress` ([sandbox egress architecture](../../../docs/sandbox-architecture.md#配置数据接纳与出网)). It uses Go standard-library `net/http` + `crypto/tls` + `crypto/x509` (with a bounded per-host leaf certificate cache) for HTTP proxy and TLS MITM interception, and `github.com/things-go/go-socks5` for SOCKS5. DNS is resolved and validated once per request with validated IPs pinned into the dial context; `Accept-Encoding: identity` is only forced when secrets are bound. No `internal/host` interfaces or host network devices are changed by this package.

```go
manager, err := egress.New(egress.Options{
    AuditRecord: func(event egress.AuditEvent) error {
        // Return nil only after appending to the host's durable audit stream.
        // The callback must be concurrency-safe and must not reenter Manager.
        return appendAuditEvent(event)
    },
})
if err != nil {
    return err
}

err = manager.Bind(ctx, egress.BindingTarget{
    SandboxID: sandboxID,
    TenantID: tenantID,
    VSockPath: vmVsockPath,
    Revision: activeRevision,
},
    types.Policy{
        Mode: "proxy",
        AllowedHosts: []string{"api.example.com"},
        MaxConnections: 256,
    },
    map[string]egress.Secret{
        "API_KEY": {
            Value: "Bearer real-host-secret",
            Hosts: []string{"api.example.com"},
            Header: "Authorization",
            Placeholder: "Bearer harmless-placeholder",
        },
    },
)
if err != nil {
    return err
}

// Only the public CA and harmless placeholders go to the guest.
caPEM := manager.CACertPEM()
binding, _ := manager.Binding(sandboxID)
_ = caPEM
_ = binding
// Install CA trust, placeholders and proxy configuration through activation.
// Keep the VM NIC disabled in proxy mode; then publish the sandbox handle.
```

`Bind` returns only after both Unix listeners exist and have mode `0600`. `Options.PrepareSocket` can grant an independently verified VMM UID/GID ownership before listeners serve requests. The production service verifies the tenant/VM/instance/vsock path, anchors the new socket inode without following symlinks, and changes ownership to the nonroot owner of the verified VMM's own vsock socket. Permissions remain 0600; a failed handoff closes the binding. Standalone managers with no callback retain their creating process's identity. For a CH vsock path `/private/vm/io/vsock`, guest connections to host vsock port 2049 arrive at `/private/vm/io/vsock_2049`; port 2050 arrives at `/private/vm/io/vsock_2050`. There is no additional `CONNECT 2049` handshake on these guest-to-host streams: they carry the HTTP proxy or SOCKS5 protocol directly. The caller must provide an absolute, clean path in a control-plane-owned runtime directory, inaccessible to guests and untrusted host processes. Provision socket access for the CH process under the same trusted host identity.

The caller supplies canonical absolute paths. Linux bind/dial operations anchor the parent directory and use a temporary `/proc/self/fd` path to avoid the Unix address-length limit on deep runtime directories. The returned listener disables automatic unlink; ownership callbacks and teardown continue to verify the canonical path and original inode. Long-path stale/live/replacement cases run through the same manager assertions.

The `ctx` argument covers binding setup. Canceling it after successful `Bind` does not revoke the sandbox. `Manager.Binding(sandboxID)` returns active (non-closing) binding metadata including `Mode`, `VSockPath`, and `Revision`. Call `Revoke(sandboxID)` when pausing, releasing or replacing a binding; it marks the binding closed immediately (so `Binding(sandboxID)` reports it inactive even if direct teardown fails and stays retained for retry), removes both listeners, cancels outstanding DNS/dials and HTTP requests, and closes all accepted, hijacked and upstream sockets. `Revoke` is idempotent. Call `Close` at daemon shutdown. A second `Bind` for the same sandbox is rejected: explicitly revoke before changing policy or credentials. Sandbox identity comes exclusively from the dedicated socket binding, never guest-supplied proxy authentication.

Modes are explicit and fail closed:

- `none` creates no egress listeners and accepts no secrets.
- `proxy` creates HTTP/CONNECT and SOCKS5 listeners and keeps the VM NIC disabled.
- `direct` requires `BindingTarget.Direct` (`DirectPolicy`). Activation installs the host policy with the VM NIC disabled and passes a `DirectPolicy` handle scoped to that VM instance. `Bind` calls `Direct.Verify(ctx)` before admitting the binding and retains `Direct.Teardown()` for `Revoke`. A verification error blocks binding. Silo enables the NIC after guest activation and policy verification, and disables it before retiring the rules. Direct mode rejects secrets because raw NIC traffic bypasses the credential-injecting proxy.

By default, existing files and sockets cause binding to fail. Restart reconciliation can set `Options.RecoverStaleSocket func(Binding, string, os.FileInfo) bool`, but must first prove exclusive ownership of that VM runtime directory and that the previous binding is dead. Even with that proof the package refuses regular files, reachable sockets, permission failures and changed inodes; only an unchanged socket with `ECONNREFUSED`/`ENOENT` can be removed. Normal teardown also checks file identity before unlinking, so it preserves replacement sockets. The exclusive-directory requirement is essential to preventing pathname replacement races.

Host and address policy:

- `AllowedHosts` contains exact ASCII DNS names or numeric IPs. Matching is case-insensitive, normalizes a terminal DNS dot, and does not support wildcards, userinfo, IP zones, ambiguous numeric spellings or Unicode names. Supply IDNs as ASCII A-labels.
- Empty `AllowedHosts` permits any destination that passes address checks. Nonempty `AllowedCIDRs` restricts every resolved address to those prefixes; when both lists are present, both constraints must pass.
- The default native resolver checks **every** A/AAAA answer before dialing any address. A mixed public/private answer is rejected entirely. Numeric dialing pins each connection to a checked address and never delegates DNS to the dialer. Upstream keepalive pooling is disabled, so each new request repeats validation.
- Private IPv4/ULA, CGNAT, loopback, link-local, cloud metadata, multicast, unspecified, documentation, benchmark, reserved and known IPv6 transition/NAT64 ranges are blocked. IPv4-mapped addresses are unmapped before checking. Public IPv6 is restricted to global unicast allocation `2000::/3`, with special-purpose ranges excluded.
- Administrators may set `Options.AllowPrivateCIDRs` to permit private unicast/CGNAT addresses explicitly included in `AllowedCIDRs`. Metadata, loopback, link-local, non-unicast and transition prefixes remain blocked. This option is a host administration decision; tenant-supplied CIDRs alone cannot enable private access.
- `Resolver`, `DialContext` and `RootCAs` are trusted host integration/test hooks. The dialer receives only checked numeric addresses and must honor context cancellation. Set `RootCAs` for a private upstream PKI; upstream certificate verification and hostname checking are always enabled.

Credential behavior:

- Secret `Value` is the complete header replacement, including an authentication scheme when required. `Placeholder == ""` overwrites that header on authorized HTTPS requests. A nonempty placeholder replaces matching occurrences in its configured header. Exact host authorization, a checked destination, TLS SNI, CONNECT authority and inner request authority must agree before substitution. `Options.AuditRecord` is required when binding secrets.
- All CONNECT requests use TLS interception and require TLS; a plaintext request inside CONNECT is rejected. Missing DNS-name SNI, mismatched SNI, changed inner Host/port and nested CONNECT are rejected. HTTP/1.1 is negotiated for interception. Production daemons pass `Options.Authority` (`*SigningAuthority`) backed by a persistent Root CA + node-level Intermediate CA (`MaxPathLen=0`) stored in node-private `credentials/pki/` (or external operator-supplied offline Root CA + node Intermediate CA paths). Each MITM TLS handshake presents `[leaf, intermediate]`, while `Manager.CACertPEM()` returns only the public Root CA certificate. Guests that trust the Root CA (via `/run/sandbox-ca.pem` or pre-baked into the base image system trust store) continue verifying HTTPS across daemon restarts and Intermediate CA rotations. When `Options.Authority` is nil, `New` generates an ephemeral in-memory Root + Intermediate CA for standalone tests. Certificate-pinned clients need compatible trust configuration.
- Placeholders in other headers or on unauthorized/non-HTTPS hosts are rejected. URL/path/query placeholders, including URL-encoded query values, are rejected instead of supporting query credential injection. Headers are inspected before hop-by-hop headers are stripped. Body contents are passed through and never used for credential substitution.
- `Options.AuditRecord func(AuditEvent) error` is the synchronous audit sink. Before changing any credential header, the proxy synchronously records the request's `inject` event. A persistence error returns a fixed HTTP 503 response and leaves all credential headers unchanged, with no upstream dial. A later request may proceed after the sink recovers.
- Within this package, secrets live only in manager memory (the host resolves them from its node-private `internal/store/credential.Store` on activation). `Secret.Value` is excluded from JSON; ordinary and Go-syntax string formatting redact `Secret` entirely. Errors and library logs do not reveal request data. Audit records contain time, tenant, sandbox, target host (clipped to 253 bytes after redaction), method (clipped to 32 bytes) and a fixed action/reason, with no path, query, headers, secret names or values. Each sandbox binding rate-limits `deny` audit events (default 10/s with burst 100, configurable via `Options.DenyAuditRate` / `Options.DenyAuditBurst`) so a misbehaving guest cannot flood the audit log or evict credential-injection records; `inject` and `allow` events are never rate-limited. The audit callback owns durability and access control; the production sink is `internal/audit.Log`.
- Literal secret reflections are redacted in response headers and streamed bodies, including across read boundaries; response trailers are discarded for secret-bearing bindings. Encoded responses are rejected for those bindings so compressed reflections cannot bypass inspection. Ordinary streaming output is released without waiting for an entire credential-sized lookahead. Authorized upstream endpoints remain a trust boundary: an endpoint can intentionally disclose an encoded or transformed credential, which generic proxy filtering cannot prevent.
- SOCKS5 permits TCP CONNECT only and applies the same host/DNS/address guards. UDP ASSOCIATE and BIND are denied. SOCKS5 is denied for bindings containing secrets, because opaque TCP cannot enforce credential/placeholder inspection. Use the HTTP/HTTPS proxy for those sandboxes. HTTP Upgrade and request trailers are also rejected.

`MaxConnections` defaults to 256 and bounds accepted conversations across both portals, including idle handshakes and hijacked connections. Excess sockets are immediately closed. Each conversation can hold one upstream socket; with upstream pooling disabled, the proxy's steady-state socket budget is at most twice the conversation limit plus its listeners. Idle I/O defaults to 90 seconds; DNS/dial/TLS setup defaults to 10 seconds. SOCKS TCP forwarding preserves half-close.

The outer HTTP proxy and each CONNECT tunnel have separate Go `http.Server` parsing boundaries. Both set `MaxHeaderBytes` to 1 MiB and `ReadHeaderTimeout` to 10 seconds. The standard library's header limit includes the request line and allows a small reader margin. Inside CONNECT these limits apply anew to every HTTP/1.1 request, including reused tunnels; continuously arriving header bytes do not extend the completion deadline. Header parsing failures close the tunnel before request hooks, upstream dialing or credential injection, and library logs are discarded. The header byte limit is not a cumulative tunnel limit and does not apply to bodies: large bodies stream upstream, and active body transfers may exceed 10 seconds while remaining subject to the binding's idle timeout. No whole-request read or write timeout truncates body streaming.

CONNECT setup has a finite deadline covering the success response, a bounded one-byte TLS record check and the TLS handshake. Plaintext is rejected with a fixed HTTP 403 response without parsing its headers. After the handshake the inner handler attaches the immutable CONNECT authority through a private request context key, normalizes origin-form URLs to HTTPS and invokes the same proxy request/response hooks and guarded transport. Guest headers cannot establish tunnel identity. Nested CONNECT and client Upgrade remain denied; unsolicited upstream protocol upgrades return a fixed HTTP 502 response. The single-connection listener reuses the original tracked socket without consuming another connection slot, and exits after the inner connection and handler close. `Revoke` and `Close` cancel and wait for these tunnel workers as well.

The tests use actual Unix proxy listeners and local HTTP/TLS/TCP upstreams behind controlled resolvers and numeric dialers, so they need no Internet access at runtime:

```sh
go test -race ./internal/egress
go vet ./internal/egress
```

Coverage includes inner CONNECT request-line/single-header/aggregate-header bounds, completion deadlines under continuous header input, large slow streaming bodies, tunnel reuse with per-request limits, parser teardown on read/write half-close or revocation, audit persistence before header mutation, denial without dialing on audit failure, recovery on the next request, HTTPS substitution and reflection redaction, cross-host and encoded placeholders, verified upstream TLS, SNI/Host mismatches, plaintext CONNECT rejection, special/mapped/NAT64 addresses, mixed DNS answers and rebinding, SOCKS5 guards and half-close, shared connection budgets, revoke during active connections/dials, closing-state visibility and revision tracking, policy ownership, direct activation gates, stale-socket recovery and replacement-inode protection.
