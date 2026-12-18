self:
{
  config,
  lib,
  pkgs,
  ...
}:
let
  inherit (lib) mkOption types;
  cfg = config.virtualisation.silo;
  packages = self.packages.${pkgs.stdenv.hostPlatform.system};
  json = pkgs.formats.json { };
  stateDir = "/var/lib/silo";
  egressState = "/var/lib/silo-egress";
  egressRuntime = "/run/silo-egress";
  dependencies = [
    "silo-cgroup.service"
    "silo-egress.service"
  ];
  idType = types.ints.between 1 4294967294;
  pathType = types.addCheck types.str (
    p: lib.hasPrefix "/" p && p != "/" && lib.path.subpath.isValid (lib.removePrefix "/" p)
  );

  # Raw JSON defaults go through the same option types as explicit settings.
  # In particular the host accounts and the daemon must agree on numeric IDs.
  field = key: type: default: description: {
    inherit key;
    option = mkOption {
      inherit type description;
      default = cfg.extraConfig.${key} or default;
    };
  };
  duration =
    key: field key types.ints.unsigned 0 "${key} in nanoseconds. Zero selects the daemon default.";
  fields = {
    listenAddr =
      field "listen_addr" types.str "127.0.0.1:8080"
        "TCP address for capability-authenticated requests.";
    adminSocketPath =
      field "admin_socket_path" pathType "/run/silo/admin.sock"
        "Local administration socket.";
    adminAllowedUIDs =
      field "admin_allowed_uids" (types.listOf types.ints.u32) [ ]
        "Local administrator UIDs.";
    dataDir = field "data_dir" pathType "${stateDir}/data" "Private artifact directory.";
    runDir =
      field "run_dir" pathType "/var/lib/silo-run"
        "Persistent instance directories accessible to the egress group.";
    storePath = field "store_path" pathType "${stateDir}/state.db" "SQLite database path.";
    egressSocketPath =
      field "egress_socket_path" pathType "${egressRuntime}/control.sock"
        "Egress control socket.";
    egressGid = field "egress_gid" idType 983 "Group allowed to traverse instance directories.";
    unpackUid = field "unpack_uid" idType 982 "UID for untrusted image extraction.";
    unpackGid = field "unpack_gid" idType 982 "Primary GID for image extraction.";
    vmmUid = field "vmm_uid" idType 981 "Cloud Hypervisor UID.";
    vmmGid = field "vmm_gid" idType config.ids.gids.kvm "Primary GID with access to /dev/kvm.";
    vmmBinary =
      field "vmm_binary" pathType "/usr/local/libexec/silo/cloud-hypervisor"
        "Pinned Cloud Hypervisor executable.";
    buildReceiptPath =
      field "build_receipt_path" pathType "${cfg.vmmBinary}.json"
        "Cloud Hypervisor build receipt.";
    consoleMode = field "console_mode" (types.enum [
      "Null"
      "Off"
      "Tty"
    ]) "Null" "Cloud Hypervisor console mode.";
    cgroupRoot =
      field "cgroup_root" pathType "/sys/fs/cgroup/silo"
        "Persistent cgroup v2 subtree for instances.";
    mkfsExt4Binary =
      field "mkfs_ext4_binary" types.str "mkfs.ext4"
        "Filesystem builder resolved from the runtime tools.";
    hostArch = field "host_arch" (types.nullOr types.str) null "Override the Go host architecture.";
    compatFingerprint =
      field "compat_fingerprint" (types.nullOr types.str) null
        "Override the host compatibility fingerprint.";
    capabilityPublicKeys =
      field "capability_public_keys" (types.attrsOf types.str) { }
        "Standard base64 Ed25519 public keys indexed by key ID.";
    egressDialTimeout = duration "egress_dial_timeout";
    maintenanceInterval = duration "maintenance_interval";
    monitorInterval = duration "monitor_interval";
    autoRenewThrottle = duration "auto_renew_throttle";
    standbyPreemptTimeout = duration "standby_preempt_timeout";
    shutdownTimeout = duration "shutdown_timeout";
  };
  registryField = key: type: default: description: {
    inherit key;
    option = mkOption {
      inherit type description;
      default = cfg.extraConfig.registry.${key} or default;
    };
  };
  registryDuration =
    key:
    registryField key types.ints.unsigned 0
      "${key} in nanoseconds. Zero selects the daemon default.";
  registryFields = {
    allowCreatePull =
      registryField "allow_create_pull" types.bool false
        "Allow CreateSandbox to pull missing remote OCI references on demand.";
    allowedRegistries =
      registryField "allowed_registries" (types.listOf types.str) [ ]
        "Allowed canonical registry host or repository prefix allowlist.";
    allowedPrivateRegistries =
      registryField "allowed_private_registries" (types.listOf types.str) [ ]
        "Exact self-hosted registry host[:port] names allowed to resolve to private CIDRs.";
    allowedPrivateCIDRs =
      registryField "allowed_private_cidrs" (types.listOf types.str) [ ]
        "Canonical private network CIDRs permitted for allowedPrivateRegistries.";
    allowInsecureHTTPRegistries =
      registryField "allow_insecure_http_registries" (types.listOf types.str) [ ]
        "Exact private registry host[:port] names permitted to use plain HTTP.";
    authFile =
      registryField "auth_file" (types.nullOr pathType) null
        "Root-private Docker config.json or OCI auth.json credential file (0400/0600, no symlinks).";
    maxConcurrentPulls =
      registryField "max_concurrent_pulls" types.ints.unsigned 0
        "Maximum concurrent remote pulls across the node. Zero selects the daemon default.";
    maxConcurrentPullsPerNamespace =
      registryField "max_concurrent_pulls_per_namespace" types.ints.unsigned 0
        "Maximum concurrent remote pulls per namespace. Zero selects the daemon default.";
    pullTimeout = registryDuration "pull_timeout";
    stallWindow = registryDuration "stall_window";
    stallMinBytes =
      registryField "stall_min_bytes" types.ints.unsigned 0
        "Minimum bytes per stall window before aborting slow-drip remote pulls. Zero selects the daemon default.";
    maxMetadataBytes =
      registryField "max_metadata_bytes" types.ints.unsigned 0
        "Maximum bytes for remote OCI index, manifest, or config blobs. Zero selects the daemon default.";
    maxCompressedPullBytes =
      registryField "max_compressed_pull_bytes" types.ints.unsigned 0
        "Maximum total compressed bytes downloaded per remote pull. Zero selects the daemon default.";
  };
  registryRaw = lib.mapAttrs' (
    name: spec: lib.nameValuePair spec.key cfg.registry.${name}
  ) registryFields;
  daemon = lib.mapAttrs' (name: spec: lib.nameValuePair spec.key cfg.${name}) fields // {
    total_capacity = {
      inherit (cfg.totalCapacity) vcpus;
      memory_mib = cfg.totalCapacity.memoryMiB;
      disk_bytes = cfg.totalCapacity.diskBytes;
    };
    registry = lib.filterAttrs (_: value: value != null) registryRaw;
  };
  account =
    user: group: uid:
    lib.nameValuePair user (
      {
        isSystemUser = true;
        inherit group;
      }
      // lib.optionalAttrs (uid != null) { inherit uid; }
    );
in
{
  options.virtualisation.silo = lib.mapAttrs (_: spec: spec.option) fields // {
    enable = lib.mkEnableOption "Silo single-host microVM sandbox daemon";
    package = mkOption {
      type = types.package;
      default = packages.silo;
      description = "Package providing silo, silo-egress and siloctl.";
    };
    runtimeTools = mkOption {
      type = types.package;
      default = packages.runtime-tools;
      description = "Host tools for filesystem creation and instance management.";
    };
    unpackUser = mkOption {
      type = types.str;
      default = "silo-unpack";
    };
    unpackGroup = mkOption {
      type = types.str;
      default = "silo-unpack";
    };
    egressUser = mkOption {
      type = types.str;
      default = "silo-egress";
    };
    egressGroup = mkOption {
      type = types.str;
      default = "silo-egress";
    };
    vmmUser = mkOption {
      type = types.str;
      default = "silo-vmm";
    };
    vmmGroup = mkOption {
      type = types.str;
      default = "kvm";
    };
    totalCapacity = {
      vcpus = mkOption {
        type = types.ints.u32;
        default = cfg.extraConfig.total_capacity.vcpus or 0;
      };
      memoryMiB = mkOption {
        type = types.ints.unsigned;
        default = cfg.extraConfig.total_capacity.memory_mib or 0;
      };
      diskBytes = mkOption {
        type = types.ints.unsigned;
        default = cfg.extraConfig.total_capacity.disk_bytes or 0;
      };
    };
    registry = lib.mapAttrs (_: spec: spec.option) registryFields;
    extraConfig = mkOption {
      type = types.attrsOf json.type;
      default = { };
      description = "Daemon JSON defaults in snake_case. Explicit module options take precedence.";
    };
  };

  config = lib.mkIf cfg.enable {
    assertions = [
      {
        assertion = lib.all (names: lib.allUnique names && lib.all (n: n != "" && n != "root") names) [
          [
            cfg.unpackUser
            cfg.egressUser
            cfg.vmmUser
          ]
          [
            cfg.unpackGroup
            cfg.egressGroup
            cfg.vmmGroup
          ]
        ];
        message = "Silo requires distinct non-root users and groups for unpack, egress and VMM.";
      }
      {
        assertion =
          cfg.unpackUid != cfg.vmmUid
          && lib.allUnique [
            cfg.unpackGid
            cfg.egressGid
            cfg.vmmGid
          ]
          && cfg.unpackGid != config.ids.gids.kvm
          && cfg.egressGid != config.ids.gids.kvm
          &&
            lib.all
              (
                user:
                !(builtins.elem "kvm" config.users.users.${user}.extraGroups)
                && !(builtins.elem user config.users.groups.kvm.members)
              )
              [
                cfg.egressUser
                cfg.unpackUser
              ];
        message = "Silo worker IDs must be distinct and egress must not have KVM access.";
      }
      {
        assertion = lib.all (n: n > 0) (lib.attrValues cfg.totalCapacity);
        message = "Silo totalCapacity requires positive vcpus, memoryMiB and diskBytes.";
      }
      {
        assertion =
          cfg.capabilityPublicKeys != { }
          && lib.all (
            id:
            lib.trim id != ""
            && builtins.match "[A-Za-z0-9+/]{42}[AEIMQUYcgkosw048]=" cfg.capabilityPublicKeys.${id} != null
          ) (lib.attrNames cfg.capabilityPublicKeys);
        message = "Silo needs named, standard Base64-encoded 32-byte Ed25519 public keys.";
      }
      {
        assertion =
          builtins.removeAttrs cfg.extraConfig (lib.attrNames daemon) == { }
          &&
            builtins.removeAttrs (cfg.extraConfig.total_capacity or { }) (lib.attrNames daemon.total_capacity)
            == { }
          &&
            builtins.removeAttrs (cfg.extraConfig.registry or { }) (lib.attrNames registryRaw)
            == { };
        message = "Silo extraConfig contains unknown daemon fields.";
      }
      {
        assertion =
          cfg.runDir != cfg.dataDir
          && cfg.runDir != stateDir
          && !(lib.hasPrefix "${stateDir}/" cfg.runDir)
          && cfg.runDir != "/run"
          && !(lib.hasPrefix "/run/" cfg.runDir)
          && cfg.adminSocketPath != cfg.egressSocketPath;
        message = "Silo requires a disk-backed instance directory outside /run and the private state directory, and distinct Unix sockets.";
      }
    ];

    environment.systemPackages = [ cfg.package ];
    environment.etc."silo/config.json".source = json.generate "silo-config.json" (
      lib.filterAttrs (_: value: value != null) daemon
    );
    users.groups = builtins.listToAttrs [
      (lib.nameValuePair cfg.unpackGroup { gid = cfg.unpackGid; })
      (lib.nameValuePair cfg.egressGroup { gid = cfg.egressGid; })
      (lib.nameValuePair cfg.vmmGroup { gid = cfg.vmmGid; })
    ];
    users.users = builtins.listToAttrs [
      (account cfg.unpackUser cfg.unpackGroup cfg.unpackUid)
      (account cfg.egressUser cfg.egressGroup null)
      (account cfg.vmmUser cfg.vmmGroup cfg.vmmUid)
    ];
    systemd.tmpfiles.rules = [
      "d ${stateDir} 0700 root root -"
      "d ${cfg.dataDir} 0700 root root -"
      "d ${cfg.runDir} 0710 root ${cfg.egressGroup} -"
      "d ${egressState} 0700 ${cfg.egressUser} ${cfg.egressGroup} -"
      "d ${egressState}/keys 0700 ${cfg.egressUser} ${cfg.egressGroup} -"
    ];

    systemd.services.silo-cgroup = {
      description = "Provision the persistent Silo cgroup v2 subtree";
      wantedBy = [ "multi-user.target" ];
      unitConfig.DefaultDependencies = false;
      before = [ "silo.service" ];
      after = [ "local-fs.target" ];
      serviceConfig = {
        Type = "oneshot";
        RemainAfterExit = true;
      };
      script = ''
        root=${lib.escapeShellArg cfg.cgroupRoot}
        mkdir -p "$root"
        for subtree in /sys/fs/cgroup "$root"; do
          echo '+cpu +memory +pids' > "$subtree/cgroup.subtree_control"
        done
      '';
    };

    systemd.services.silo-egress = {
      description = "Silo unprivileged egress proxy";
      wantedBy = [ "multi-user.target" ];
      after = [ "systemd-tmpfiles-setup.service" ];
      unitConfig.RequiresMountsFor = [
        egressState
        cfg.runDir
      ];
      serviceConfig = {
        Type = "exec";
        RestartSec = 2;
        LimitNOFILE = 65536;
        ExecStart = lib.concatStringsSep " " [
          "${cfg.package}/bin/silo-egress"
          "--control-socket=${cfg.egressSocketPath}"
          "--socket-mode=0660"
          "--key-dir=${egressState}/keys"
          "--audit-log=${egressState}/audit.jsonl"
        ];
        User = cfg.egressUser;
        Group = cfg.egressGroup;
        RuntimeDirectory = "silo-egress";
        RuntimeDirectoryMode = "0700";
        StateDirectory = "silo-egress silo-egress/keys";
        StateDirectoryMode = "0700";
        UMask = "0007";
        Restart = "on-failure";
        NoNewPrivileges = true;
        CapabilityBoundingSet = "";
        AmbientCapabilities = "";
        PrivateTmp = true;
        PrivateDevices = true;
        ProtectSystem = "strict";
        ProtectHome = true;
        ProtectKernelTunables = true;
        ProtectKernelModules = true;
        ProtectControlGroups = true;
        RestrictSUIDSGID = true;
        LockPersonality = true;
        ReadWritePaths = [
          egressRuntime
          egressState
          cfg.runDir
        ];
      };
    };

    systemd.services.silo = {
      description = "Silo sandbox control and workload relay";
      wantedBy = [ "multi-user.target" ];
      requires = dependencies;
      wants = [ "network-online.target" ];
      after = dependencies ++ [ "network-online.target" ];
      unitConfig.RequiresMountsFor = [
        stateDir
        cfg.runDir
      ];
      restartTriggers = [ config.environment.etc."silo/config.json".source ];
      path = [ cfg.runtimeTools ];
      serviceConfig = {
        Type = "exec";
        ExecStart = "${cfg.package}/bin/silo serve --config=/etc/silo/config.json";
        StateDirectory = "silo";
        StateDirectoryMode = "0700";
        RuntimeDirectory = "silo";
        RuntimeDirectoryMode = "0755";
        UMask = "0077";
        Restart = "on-failure";
        RestartSec = 2;
        KillMode = "process";
        SendSIGKILL = false;
        TimeoutStopSec = 60;
        LimitNOFILE = 65536;
      };
    };
  };
}
