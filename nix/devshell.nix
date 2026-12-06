{ pkgs }:
pkgs.mkShell {
  packages = with pkgs; [
    go
    rustc
    cargo
    rustfmt
    clippy
    just
    ripgrep
    golangci-lint
    nushell
    python3
    util-linux
    coreutils
    file
    git
    erofs-utils
    e2fsprogs
    umoci
    skopeo
    iproute2
    nftables
    cpio
    binutils
    systemd
    bindfs
    procps
    gnutar
    gzip
  ];
}
