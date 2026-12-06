#!/usr/bin/env bash
set -euo pipefail
project_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
materials_dir=${1:?usage: run-guest-image.sh MATERIALS_DIR [GUEST_DIR] [ARTIFACTS_DIR]}
guest_dir=${2:-"$project_root/build/guest"}
artifacts_dir=${3:-"$project_root/build/guest-image"}
: "${GUEST_ROOTFS_DIR:?set GUEST_ROOTFS_DIR to a complete guest userspace rootfs; see scripts/README.md}"
materials_dir=$(realpath -- "$materials_dir")
guest_dir=$(realpath -- "$guest_dir")
export SANDBOX_GUEST_ROOTFS
SANDBOX_GUEST_ROOTFS=$(realpath -e -- "$GUEST_ROOTFS_DIR")
[[ -d $SANDBOX_GUEST_ROOTFS && $SANDBOX_GUEST_ROOTFS != / ]] || {
  printf 'GUEST_ROOTFS_DIR must be a dedicated rootfs directory, not the host root.\n' >&2; exit 1;
}
mkdir -p -- "$artifacts_dir"
artifacts_dir=$(realpath -- "$artifacts_dir")

# The rootfs contains genuine systemd, tools and all guest runtime dependencies.
# It is copied into the OCI fixture; no host root is mounted into the guest.
export SANDBOX_GUEST_HYPERVISOR="$materials_dir/cloud-hypervisor"
export SANDBOX_GUEST_KERNEL="$materials_dir/bzImage"
export SANDBOX_GUEST_DIR="$guest_dir"
export SANDBOX_GUEST_IMAGE_ARTIFACTS="$artifacts_dir"
export SANDBOX_REQUIRE_EROFS_TESTS=1
bash "$project_root/scripts/check-kernel.sh" "$materials_dir/kernel.config"

if [[ $(id -u) -eq 0 ]]; then
  exec go -C "$project_root" test -tags=guest_image ./test/e2e/guestimage \
    -run '^TestGuestOCIFileViewAndCOW$' -count=1 -v -timeout=25m
fi

# merged-oci-erofs-v1 invokes native umoci and requires effective UID 0 with
# subordinate UID/GID mappings to preserve ownership and xattrs without host root.
mkdir -p -- "$project_root/build"
test_bin=$(mktemp "$project_root/build/.guestimage.test.XXXXXXXX")
trap 'rm -f -- "$test_bin"' EXIT
go -C "$project_root" test -tags=guest_image -c -o "$test_bin" ./test/e2e/guestimage
unshare --user --map-auto --map-root-user -- \
  "$test_bin" -test.run='^TestGuestOCIFileViewAndCOW$' -test.count=1 -test.v -test.timeout=25m
