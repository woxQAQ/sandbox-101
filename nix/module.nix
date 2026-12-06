# Thin NixOS adapter mapping the standard Linux Silo deployment contract
# (deploy/host/) onto NixOS declarative options. Silo itself does not depend
# on NixOS.
self:
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.virtualisation.silo;
  yamlFormat = pkgs.formats.yaml { };
  defaultPackages = self.packages.${pkgs.stdenv.hostPlatform.system};

  nftTableBody =
    let
      raw = builtins.readFile (self + "/deploy/host/sandbox-engine.nft");
      stripped = builtins.replaceStrings [ "table inet sandbox_engine {" ] [ "" ] raw;
    in
    lib.removeSuffix "}" (lib.strings.trim stripped);

  baseConfig = {
    state-dir = cfg.stateDir;
    socket = cfg.socket;
    listen = cfg.listen;
    root-token-file = cfg.rootTokenFile;
    mode = "serve";
    log-level = cfg.logLevel;
    log-format = cfg.logFormat;
    cloud-hypervisor = cfg.cloudHypervisor;
    cgroup-root = cfg.cgroupRoot;
    io-max = cfg.ioMax;
    vmm-uid = cfg.vmmUid;
    vmm-gid = cfg.vmmGid;
  }
  // lib.optionalAttrs (cfg.buildReceipt != null) {
    build-receipt = cfg.buildReceipt;
  }
  // cfg.extraConfig;

  configFile = yamlFormat.generate "silo.yaml" baseConfig;
in
{
  options.virtualisation.silo = {
    enable = lib.mkEnableOption "Silo single-host microVM sandbox daemon";

    package = lib.mkOption {
      type = lib.types.package;
      default = defaultPackages.silo;
      description = "Package providing bin/silo and bin/siloctl.";
    };

    runtimeTools = lib.mkOption {
      type = lib.types.package;
      default = defaultPackages.runtime-tools;
      description = "Pinned host tool closure (erofs-utils, e2fsprogs, umoci, iproute2, nftables).";
    };

    stateDir = lib.mkOption {
      type = lib.types.str;
      default = "/var/lib/silo";
      description = "Private 0700 state directory holding SQLite, artifacts, and secrets.";
    };

    socket = lib.mkOption {
      type = lib.types.str;
      default = "/run/silo/management.sock";
      description = "Local SO_PEERCRED-authenticated management Unix socket.";
    };

    listen = lib.mkOption {
      type = lib.types.str;
      default = "127.0.0.1:7777";
      description = "Business HTTP listener address.";
    };

    rootTokenFile = lib.mkOption {
      type = lib.types.str;
      default = "/etc/silo/root-token";
      description = "Path to a private 0600 file containing the >=32-char root bearer token.";
    };

    cloudHypervisor = lib.mkOption {
      type = lib.types.str;
      default = "/usr/local/libexec/silo/cloud-hypervisor";
      description = "Path to the pinned static Cloud Hypervisor binary.";
    };

    buildReceipt = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      description = "Optional path to cloud-hypervisor.json (defaults to <cloudHypervisor>.json).";
    };

    cgroupRoot = lib.mkOption {
      type = lib.types.str;
      default = "/sys/fs/cgroup/silo";
      description = "Persistent cgroup v2 root provisioned outside silo.service.";
    };

    ioMax = lib.mkOption {
      type = lib.types.str;
      default = "";
      description = "Explicit cgroup v2 io.max backing-device budget (e.g. '259:0 rbps=... wbps=...').";
    };

    vmmUser = lib.mkOption {
      type = lib.types.str;
      default = "silo-vmm";
      description = "Dedicated unprivileged system user running Cloud Hypervisor processes.";
    };

    vmmGroup = lib.mkOption {
      type = lib.types.str;
      default = "kvm";
      description = "Primary group for vmmUser (must grant /dev/kvm access without supplementary groups).";
    };

    vmmUid = lib.mkOption {
      type = lib.types.int;
      default = 987;
      description = "Fixed numeric UID for vmmUser (passed to silo config as vmm-uid).";
    };

    vmmGid = lib.mkOption {
      type = lib.types.int;
      default = config.ids.gids.kvm;
      defaultText = lib.literalExpression "config.ids.gids.kvm";
      description = "Primary numeric GID passed to silo config as vmm-gid (defaults to kvm GID).";
    };

    logLevel = lib.mkOption {
      type = lib.types.enum [
        "debug"
        "info"
        "warn"
        "error"
      ];
      default = "info";
      description = "Daemon log level.";
    };

    logFormat = lib.mkOption {
      type = lib.types.enum [
        "text"
        "json"
      ];
      default = "json";
      description = "Daemon stderr log format.";
    };

    environmentFile = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      description = "Optional EnvironmentFile for runtime overrides such as SILO_IO_MAX.";
    };

    configureNftables = lib.mkOption {
      type = lib.types.bool;
      default = true;
      description = "Load deploy/host/sandbox-engine.nft as networking.nftables.tables.sandbox_engine.";
    };

    configureSysctl = lib.mkOption {
      type = lib.types.bool;
      default = true;
      description = "Enable net.ipv4.ip_forward = 1 for direct-mode egress.";
    };

    extraConfig = lib.mkOption {
      type = lib.types.attrsOf lib.types.anything;
      default = { };
      description = "Additional flat hyphenated keys merged into /etc/silo/config.yaml.";
    };
  };

  config = lib.mkIf cfg.enable {
    environment.systemPackages = [ cfg.package ];

    users.groups = lib.mkIf (cfg.vmmGroup != "kvm") {
      ${cfg.vmmGroup}.gid = cfg.vmmGid;
    };
    users.users.${cfg.vmmUser} = {
      isSystemUser = true;
      uid = cfg.vmmUid;
      group = cfg.vmmGroup;
      description = "Unprivileged Cloud Hypervisor worker identity for Silo";
    };

    boot.kernel.sysctl = lib.mkIf cfg.configureSysctl {
      "net.ipv4.ip_forward" = 1;
    };

    networking.nftables = lib.mkIf cfg.configureNftables {
      enable = true;
      tables.sandbox_engine = {
        family = "inet";
        content = nftTableBody;
      };
    };

    environment.etc."silo/config.yaml".source = configFile;

    systemd.services.silo-cgroup = {
      description = "Provision persistent cgroup v2 root for Silo microVMs";
      wantedBy = [ "multi-user.target" ];
      before = [ "silo.service" ];
      after = [ "local-fs.target" ];
      unitConfig.DefaultDependencies = false;
      serviceConfig = {
        Type = "oneshot";
        RemainAfterExit = true;
        ExecStart = "${pkgs.runtimeShell} -eu -c 'mkdir -p ${lib.escapeShellArg cfg.cgroupRoot} && for ctrl in cpu memory io pids; do printf \"+%s\" \"$ctrl\" > /sys/fs/cgroup/cgroup.subtree_control 2>/dev/null || true; printf \"+%s\" \"$ctrl\" > ${lib.escapeShellArg cfg.cgroupRoot}/cgroup.subtree_control; done'";
      };
    };

    systemd.services.silo = {
      description = "Silo single-host sandbox control and workload relay";
      wantedBy = [ "multi-user.target" ];
      wants = [
        "network-online.target"
        "silo-cgroup.service"
      ];
      after = [
        "network-online.target"
        "nftables.service"
        "silo-cgroup.service"
      ];
      unitConfig.RequiresMountsFor = cfg.stateDir;
      path = [ cfg.runtimeTools ];
      serviceConfig = {
        Type = "simple";
        ExecStart = "${cfg.package}/bin/silo --config=/etc/silo/config.yaml";
        StateDirectory = "silo";
        StateDirectoryMode = "0700";
        RuntimeDirectory = "silo";
        RuntimeDirectoryMode = "0700";
        UMask = "0077";
        Restart = "on-failure";
        RestartSec = 2;
        KillMode = "process";
        SendSIGKILL = false;
        TimeoutStopSec = 60;
        LimitNOFILE = 65536;
      }
      // lib.optionalAttrs (cfg.environmentFile != null) {
        EnvironmentFile = cfg.environmentFile;
      };
    };
  };
}
