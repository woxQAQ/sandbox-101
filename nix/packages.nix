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
        pkgs.lib.hasPrefix "target" rel
        || pkgs.lib.hasPrefix "build" rel
        || pkgs.lib.hasPrefix "bin" rel
        || pkgs.lib.hasPrefix "tools" rel
        || pkgs.lib.hasPrefix "guest" rel
        || pkgs.lib.hasPrefix "e2e" rel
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

  silo = pkgs.buildGoModule {
    pname = "silo";
    version = "0.1.0";
    src = goSrc;
    vendorHash = "sha256-9Y0OOxY4tYURPE7nkZWVjajO+9pL3H2z3O2j2x+BeMc=";
    env.CGO_ENABLED = 0;
    subPackages = [
      "cmd/silo"
      "cmd/silo-egress"
      "cmd/siloctl"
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

  guest-initramfs = pkgs.runCommand "silo-guest-initramfs" {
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
    name = "silo-runtime-tools";
    paths = with pkgs; [
      erofs-utils
      e2fsprogs
      umoci
      iproute2
      procps
      util-linux
    ];
  };

  runtime-env = pkgs.symlinkJoin {
    name = "silo-runtime-env";
    paths = [
      silo
      runtime-tools
    ];
  };
in
{
  default = silo;
  inherit
    silo
    guest-static
    guest-initramfs
    runtime-tools
    runtime-env
    ;
}
