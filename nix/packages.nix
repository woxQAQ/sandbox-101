{ pkgs, self }:
let
  cross =
    if pkgs.stdenv.hostPlatform.system == "x86_64-linux" then
      pkgs.pkgsCross.musl64
    else
      pkgs.pkgsCross.aarch64-multiplatform-musl;

  goSrc = pkgs.lib.cleanSourceWith {
    src = self;
    filter =
      path: _type:
      let
        rel = pkgs.lib.removePrefix (toString self + "/") (toString path);
      in
      !(
        pkgs.lib.hasPrefix "references" rel
        || pkgs.lib.hasPrefix "target" rel
        || pkgs.lib.hasPrefix "build" rel
        || pkgs.lib.hasPrefix "bin" rel
        || pkgs.lib.hasPrefix "tools" rel
        || pkgs.lib.hasPrefix "guest" rel
        || pkgs.lib.hasPrefix "docs" rel
        || pkgs.lib.hasPrefix ".git" rel
      );
  };

  guestSrc = pkgs.lib.cleanSourceWith {
    src = self;
    filter =
      path: _type:
      let
        rel = pkgs.lib.removePrefix (toString self + "/") (toString path);
      in
      toString path == toString self
      || builtins.elem rel [
        "Cargo.toml"
        "Cargo.lock"
        "guest"
      ]
      || pkgs.lib.hasPrefix "guest/" rel;
  };

  haven = pkgs.buildGoModule {
    pname = "haven";
    version = "0.1.0";
    src = goSrc;
    vendorHash = "sha256-RcEzCEP20eiSkwgSQXeF8inD6auw8b3eZh1tElX3Eoo=";
    env.CGO_ENABLED = 0;
    subPackages = [
      "cmd/haven"
      "cmd/havenctl"
    ];
    ldflags = [
      "-s"
      "-w"
    ];
    doCheck = false;
  };

  guest-static = cross.pkgsStatic.rustPlatform.buildRustPackage {
    pname = "sandbox-guest";
    version = "0.1.0";
    src = guestSrc;
    cargoLock.lockFile = self + "/Cargo.lock";
    nativeBuildInputs = [ pkgs.binutils ];
    postInstall = ''
      for executable in sandbox-agent sandbox-init; do
        if readelf -l "$out/bin/$executable" | grep -q INTERP; then
          echo "guest executable has a dynamic interpreter: $executable" >&2
          exit 1
        fi
        if readelf -d "$out/bin/$executable" | grep -q NEEDED; then
          echo "guest executable has dynamic dependencies: $executable" >&2
          exit 1
        fi
      done
    '';
    cargoBuildFlags = [
      "-p"
      "sandbox-agent"
      "-p"
      "sandbox-init"
    ];
    doCheck = false;
  };

  guest-initramfs = pkgs.runCommand "haven-guest-initramfs" {
    nativeBuildInputs = [ pkgs.cpio ];
  } ''
    mkdir -p "$out" stage
    install -m 0755 "${guest-static}/bin/sandbox-agent" "$out/sandbox-agent"
    install -m 0755 "${guest-static}/bin/sandbox-init" "$out/sandbox-init"
    install -m 0755 "${guest-static}/bin/sandbox-init" stage/init
    touch -d @0 stage/init
    printf 'init\0' | cpio --quiet -D stage --null -o -H newc --owner=0:0 --reproducible > "$out/initramfs"
    chmod 0644 "$out/initramfs"
  '';

  runtime-tools = pkgs.symlinkJoin {
    name = "haven-runtime-tools";
    paths = with pkgs; [
      erofs-utils
      e2fsprogs
      umoci
      iproute2
      nftables
      procps
      util-linux
    ];
  };

  runtime-env = pkgs.symlinkJoin {
    name = "haven-runtime-env";
    paths = [
      haven
      runtime-tools
    ];
  };
in
{
  default = haven;
  inherit
    haven
    guest-static
    guest-initramfs
    runtime-tools
    runtime-env
    ;
}
