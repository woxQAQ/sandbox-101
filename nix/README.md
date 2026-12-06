# Optional Nix Entrypoint

Haven's deployment contract is standard Linux (FHS paths, systemd, nftables, cgroup v2, static binaries, and OCI layouts) and does not assume NixOS. `flake.nix` + `nix/` provide an optional, thin packaging and runtime entrypoint for development and running on machines with Nix.

## Development shell

```nu
nix develop --command just test check test-race
nix develop --command just lint
nix develop --command just test-native
```

## Packages and apps (works on any Linux with Nix)

| Output | Contents |
|---|---|
| `.#haven` (default) | Static `bin/haven` and `bin/havenctl` (`CGO_ENABLED=0`) |
| `.#guest-static` | Cross-compiled static musl `bin/sandbox-agent` and `bin/sandbox-init` |
| `.#guest-initramfs` | Packaged `{sandbox-agent,sandbox-init,initramfs}` matching `build/guest/` |
| `.#runtime-tools` | Pinned host tools (`erofs-utils`, `e2fsprogs`, `umoci`, `iproute2`, `nftables`, `procps`, `util-linux`) |
| `.#runtime-env` | Combined `.#haven` + `.#runtime-tools` for `nix shell` / direct runs |

```nu
nix build .#haven .#guest-initramfs .#runtime-tools
nix run .#haven -- --config /etc/haven/config.yaml --mode doctor
nix shell .#runtime-env -c havenctl admin status
```

Pinned Cloud Hypervisor (`deploy/host/cloud-hypervisor-revision`) and the guest kernel (`image/boot/`) remain decoupled heavy assets supplied per [deploy/host/README.md](../deploy/host/README.md).

## Optional NixOS module (`nixosModules.haven`)

For NixOS hosts, `nix/module.nix` maps the exact standard Linux deployment contract (`deploy/host/sandbox-engine.nft`, `haven-cgroup.service`, `haven.service`, `net.ipv4.ip_forward = 1`, `haven-vmm` user with primary group `kvm`, and `runtime-tools` on `PATH`):

```nix
{
  imports = [ haven.nixosModules.haven ];

  virtualisation.haven = {
    enable = true;
    rootTokenFile = "/etc/haven/root-token";
    ioMax = "259:0 rbps=209715200 wbps=209715200";
  };
}
```

Initialize and verify with the exact same standard commands:

```nu
haven --config /etc/haven/config.yaml --mode doctor
haven --config /etc/haven/config.yaml --init
systemctl restart haven
```
