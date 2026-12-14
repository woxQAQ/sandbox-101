#!/usr/bin/env bash
set -euo pipefail

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
base_tmp="${RUNNER_TEMP:-${TMPDIR:-/tmp}}"
work=$(mktemp -d "$base_tmp/silo-btrfs.XXXXXXXX")
img="$work/btrfs.img"
root_mnt="$work/root"
subvol_mnt="$work/subvol"
bin_dir="$work/bins"

cleanup() {
  sudo umount "$subvol_mnt" 2>/dev/null || true
  sudo umount "$root_mnt" 2>/dev/null || true
  rm -rf -- "$work"
}
trap cleanup EXIT

mkdir -p "$root_mnt" "$subvol_mnt" "$bin_dir"
truncate -s 256M "$img"
mkfs.btrfs -q "$img"

sudo mount -o loop "$img" "$root_mnt"
sudo btrfs subvolume create "$root_mnt/@silo" >/dev/null
sudo umount "$root_mnt"

sudo mount -o loop,subvol=@silo "$img" "$subvol_mnt"
sudo install -d -o "$(id -u)" -g "$(id -g)" -m 0700 "$subvol_mnt/user-tmp"
sudo install -d -o 0 -g 0 -m 0700 "$subvol_mnt/root-tmp"

go -C "$root" test -race -c -o "$bin_dir/storage.test" ./internal/host/storage
go -C "$root" test -race -c -o "$bin_dir/silo.test" ./cmd/silo
go -C "$root" test -race -c -o "$bin_dir/store.test" ./internal/store/sqlite

failed=()
run_suite() {
  local name=$1
  shift
  echo "==> $name"
  if ! "$@"; then
    failed+=("$name")
  fi
}

run_suite "unprivileged storage.test" env SANDBOX_REQUIRE_BTRFS_SUBVOL_TEST=1 TMPDIR="$subvol_mnt/user-tmp" "$bin_dir/storage.test" -test.v -test.count=1 -test.timeout=2m
run_suite "unprivileged silo.test" env SANDBOX_REQUIRE_BTRFS_SUBVOL_TEST=1 TMPDIR="$subvol_mnt/user-tmp" "$bin_dir/silo.test" -test.v -test.count=1 -test.timeout=2m
run_suite "unprivileged store.test" env SANDBOX_REQUIRE_BTRFS_SUBVOL_TEST=1 TMPDIR="$subvol_mnt/user-tmp" "$bin_dir/store.test" -test.v -test.count=1 -test.timeout=2m

run_suite "privileged storage.test" sudo env SANDBOX_REQUIRE_BTRFS_SUBVOL_TEST=1 TMPDIR="$subvol_mnt/root-tmp" "$bin_dir/storage.test" -test.v -test.count=1 -test.timeout=2m
run_suite "privileged silo.test" sudo env SANDBOX_REQUIRE_BTRFS_SUBVOL_TEST=1 TMPDIR="$subvol_mnt/root-tmp" "$bin_dir/silo.test" -test.v -test.count=1 -test.timeout=2m
run_suite "privileged store.test" sudo env SANDBOX_REQUIRE_BTRFS_SUBVOL_TEST=1 TMPDIR="$subvol_mnt/root-tmp" "$bin_dir/store.test" -test.v -test.count=1 -test.timeout=2m

if (( ${#failed[@]} > 0 )); then
  printf 'FAILED (%d):\n' "${#failed[@]}" >&2
  printf '  - %s\n' "${failed[@]}" >&2
  exit 1
fi
