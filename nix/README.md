# Optional Nix Entrypoint

Silo's deployment contract is standard Linux (FHS paths, systemd, nftables, cgroup v2, static binaries, and OCI layouts) and does not assume NixOS. `flake.nix` + `nix/` provide an optional, thin packaging and runtime entrypoint for development and running on machines with Nix.

## Development shell

```nu
nix develop --command just test check test-race
nix develop --command just lint
nix develop --command just test-native
```

## Packages and apps (works on any Linux with Nix)

| Output | Contents |
|---|---|
| `.#silo` (default) | Static `bin/silo` and `bin/siloctl` (`CGO_ENABLED=0`) |
| `.#guest-static` | Cross-compiled static musl `bin/sandbox-agent` and `bin/sandbox-init` |
| `.#guest-initramfs` | Packaged `{sandbox-agent,sandbox-init,initramfs}` matching `build/guest/` |
| `.#runtime-tools` | Pinned host tools (`erofs-utils`, `e2fsprogs`, `umoci`, `iproute2`, `nftables`, `procps`, `util-linux`) |
| `.#runtime-env` | Combined `.#silo` + `.#runtime-tools` for `nix shell` / direct runs |

```nu
nix build .#silo .#guest-initramfs .#runtime-tools
nix run .#silo -- --config /etc/silo/config.yaml --mode doctor
nix shell .#runtime-env -c siloctl admin status
```

Pinned Cloud Hypervisor (`deploy/host/cloud-hypervisor-version`, `deploy/host/fetch-cloud-hypervisor.sh`) and the guest kernel (`image/boot/`) remain decoupled heavy assets supplied per [deploy/host/README.md](../deploy/host/README.md).

## Optional NixOS module (`nixosModules.silo`)

For NixOS hosts, `nix/module.nix` maps the exact standard Linux deployment contract (`deploy/host/sandbox-engine.nft`, `silo-cgroup.service`, `silo.service`, `net.ipv4.ip_forward = 1`, `silo-vmm` user with primary group `kvm`, and `runtime-tools` on `PATH`):

```nix
{
  imports = [ silo.nixosModules.silo ];

  virtualisation.silo = {
    enable = true;
    rootTokenFile = "/etc/silo/root-token";
    ioMax = "259:0 rbps=209715200 wbps=209715200";
  };
}
```

Initialize and verify with the exact same standard commands:

```nu
silo --config /etc/silo/config.yaml --mode doctor
silo --config /etc/silo/config.yaml --init
systemctl restart silo
```
