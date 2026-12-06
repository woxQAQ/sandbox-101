#!/usr/bin/env bash
set -euo pipefail
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)

if [[ ${1:-} == --inside ]]; then
  run=$2
  [[ $(id -u) == 0 && $(id -g) == 0 &&
     $(readlink /proc/self/ns/user) != "$FS_PARENT_USER" &&
     $(readlink /proc/self/ns/mnt) != "$FS_PARENT_MNT" &&
     $(readlink /proc/self/ns/pid) != "$FS_PARENT_PID" ]] || {
    echo 'fresh root user/mount/PID namespaces required' >&2
    exit 1
  }
  mount -t tmpfs -o mode=1777,nosuid,nodev tmpfs "$run/fixtures"
  unset FS_IDENTITY_CHILD FS_WORKLOAD_PROBE FS_PROBE_ALLOWED FS_PROBE_SENTINEL FS_PROBE_SENTINEL_DEV FS_PROBE_SENTINEL_INO
  export TMPDIR="$run/fixtures" FS_IDENTITY_REQUIRED=1
  exec "$run/fs_identity" --test-threads=1 --show-output
fi

for tool in cargo python3 unshare newuidmap newgidmap timeout mount; do
  command -v "$tool" >/dev/null || { echo "missing tool: $tool" >&2; exit 1; }
done
run=$(mktemp -d /tmp/guest-fs-isolation.XXXXXXXX)
trap 'rm -rf -- "$run"' EXIT
chmod 755 "$run"
mkdir "$run/fixtures"
binary=$(
  cd "$root" &&
  cargo test --locked -p sandbox-agent --features filesystem-fixtures --test fs_identity --no-run --message-format=json |
  python3 -c 'import json, sys; bins = [r["executable"] for r in map(json.loads, sys.stdin) if r.get("reason") == "compiler-artifact" and r["target"]["name"] == "fs_identity" and "test" in r["target"]["kind"] and r.get("executable")]; assert len(bins) == 1, bins; print(bins[0])'
)
install -m 0755 "$binary" "$run/fs_identity"
export FS_PARENT_USER FS_PARENT_MNT FS_PARENT_PID
FS_PARENT_USER=$(readlink /proc/self/ns/user)
FS_PARENT_MNT=$(readlink /proc/self/ns/mnt)
FS_PARENT_PID=$(readlink /proc/self/ns/pid)
timeout --kill-after=5s 90s unshare --user --map-auto --map-root-user --mount --pid --fork --kill-child=KILL --mount-proc --propagation private -- bash "$root/scripts/run-guest-fs-isolation.sh" --inside "$run"
